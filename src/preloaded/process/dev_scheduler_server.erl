%%% @doc A long-lived server that schedules messages for a process.
%%% It acts as a deliberate 'bottleneck' to prevent the server accidentally
%%% assigning multiple messages to the same slot.
-module(dev_scheduler_server).
-export([start/3, schedule/2, stop/1]).
-export([info/1]).
-include_lib("eunit/include/eunit.hrl").
-include("include/hb.hrl").

%%% By default, we wait 10 seconds for a response from the scheduler before
%%% throwing an error on the client. If the scheduler is not able to sequence
%%% the message within this time, it will be discarded upon recipient by the
%%% server. This avoids situations in which the client did not receive 
%%% confirmation of the assignment, but the scheduler still processes it.
-define(DEFAULT_TIMEOUT, 10000).

%% @doc How long a scheduler server waits for a message before it stops,
%% unless the node's `max_idle' option gives another.
-define(DEFAULT_MAX_IDLE, 300_000).
%%% At most this many queued schedule requests share one store flush.
-define(MAX_BATCH, 32).

%% @doc Start a scheduling server for a given computation. Once the server has
%% started it attempts to register on the message ID for the process definition.
%% If there is already a scheduler registered on the message ID, it will return
%% the existing PID and log a warning. If the read of the latest assignment
%% raises, the server does not start, and the exception is raised again in the
%% caller.
start(ProcID, Proc, Opts) ->
    ?event(scheduling, {starting_scheduling_server, {proc_id, ProcID}}),
    case mode(Opts, disabled) of
        disabled ->
            throw({scheduling_disabled_on_node, {requested_for, ProcID}});
        _ -> ok
    end,
    Ref = make_ref(),
    Caller = self(),
    {Server, MonRef} = spawn_monitor(
        fun() ->
            % Before we start, register the scheduler name.
            case hb_name:register(dev_scheduler_registry:name(ProcID, Opts)) of
                ok -> ok;
                error ->
                    % Another scheduler is already registered on the process
                    % message ID, so we return the existing PID to the caller
                    % rather than our own.
                    ExistingPid = dev_scheduler_registry:find(ProcID, false, Opts),
                    ?event(
                        warning,
                        {another_scheduler_is_already_registered,
                            {process_message_id, ProcID},
                            {existing_pid, ExistingPid}
                        }
                    ),
                    % ...and stop here. Going on would write the spawn again
                    % and run a second, unregistered server for the process,
                    % which could hand out a slot the registered one also
                    % hands out.
                    case is_pid(ExistingPid) of
                        true ->
                            Caller ! {ok, Ref, ExistingPid},
                            exit(normal);
                        false ->
                            % The registered server exited between our
                            % registration and the lookup: take the name.
                            case hb_name:register(dev_scheduler_registry:name(ProcID, Opts)) of
                                ok -> ok;
                                error ->
                                    Caller !
                                        {error, Ref, error,
                                            {scheduler_registration_race, ProcID}, []},
                                    exit(normal)
                            end
                    end
            end,
            % Write the process to the cache. We are the provider-of-last-resort
            % for this data.
            % A failure answers the caller instead of leaving it waiting.
            try
                {ok, _} = dev_scheduler_cache:write_spawn(Proc, Opts),
                ok = dev_scheduler_cache:flush(Opts)
            catch SpawnClass:SpawnReason:SpawnStack ->
                hb_name:unregister(dev_scheduler_registry:name(ProcID, Opts)),
                Caller ! {error, Ref, SpawnClass, SpawnReason, SpawnStack},
                exit(normal)
            end,
            HashpathAlg = hb_path:hashpath_alg(Proc, Opts),
            ok = forget_unsettled(hb_util:human_id(ProcID)),
            {CurrentSlot, BaseStateHashpath} =
                try dev_scheduler_cache:latest(ProcID, Opts) of
                    not_found ->
                        ?event({starting_new_schedule, {proc_id, ProcID}}),
                        {-1, undefined};
                    {Slot, Latest} ->
                        % A crash can leave the last assignments written
                        % without their index rows: the rows follow each
                        % assignment, and what is on disk is a prefix of
                        % the writes, so at most the last batch's. Write
                        % those rows again.
                        ok = repair_index(ProcID, Slot, Latest, Opts),
                        % No assignment of this process is stamped at or
                        % before its last, whatever the clock says now.
                        ok = raise_clock(hb_util:int(hb_ao:get(<<"timestamp">>,
                            Latest, 0, #{ <<"hashpath">> => ignore })), Opts),
                        % The next assignment applies to the state after the
                        % latest one, as `do_assign/3' sets it.
                        {
                            Slot,
                            next_hashpath(
                                hb_ao:get_first(
                                    [
                                        {Latest, <<"base-hashpath">>},
                                        {Latest, <<"hash-chain">>}
                                    ],
                                    #{ <<"hashpath">> => ignore }
                                ),
                                Latest,
                                #{ hashpath_alg => HashpathAlg, opts => Opts }
                            )
                        }
                catch Class:Reason:Stacktrace ->
                    Caller ! {error, Ref, Class, Reason, Stacktrace},
                    exit(normal)
                end,
            {Wallets, CommitmentSpec} =
                try signing(Proc, Opts)
                catch SignClass:SignReason:SignStack ->
                    Caller ! {error, Ref, SignClass, SignReason, SignStack},
                    exit(normal)
                end,
            ?event(
                {scheduler_got_process_info,
                    {proc_id, ProcID},
                    {initial_slot, CurrentSlot},
                    {base_state_hashpath, BaseStateHashpath}
                }
            ),
            % What is on disk now is durable; in `aggressive' mode a client
            % is answered before its write, so nothing is held back.
            ok =
                case mode(Opts, remote_confirmation) of
                    aggressive -> dev_scheduler_cache:clear_durable(ProcID);
                    _ -> dev_scheduler_cache:set_durable(ProcID, CurrentSlot)
                end,
            Caller ! {ok, Ref, self()},
            server(compute_head(with_uploader(
                #{
                    id => ProcID,
                    max_idle => hb_opts:get(max_idle, ?DEFAULT_MAX_IDLE, Opts),
                    current => CurrentSlot,
                    base_state_hashpath => BaseStateHashpath,
                    hashpath_alg => HashpathAlg,
                    wallets => Wallets,
                    committment_spec => CommitmentSpec,
                    mode => mode(Opts, remote_confirmation),
                    opts => Opts,
                    proc => Proc,
                    % Batches whose flushes are under way, oldest first, as
                    % {Seq, Ref, Slot, Written, IDs}; `flushing' maps each
                    % flush Ref to its batch's Seq.
                    inflight => queue:new(),
                    flushing => #{},
                    batches => 0,
                    % The IDs (ID => slot) of the in-flight batches, whose
                    % rows the store may not have yet (`appender/2').
                    unwritten => #{},
                    appender => undefined,
                    keep_item_bytes => hb_item_bytes:archived(ProcID, Opts),
                    % Publishes each confirmed slot to Arweave, off this
                    % loop (`dev_scheduler_uploader'), for a process in an
                    % upload mode (`with_uploader/1').
                    uploader => undefined,
                    % The senders this server has seen while it uploads, and
                    % so made join the archived set (`joins/2').
                    joined => #{}
                }
            )))
        end
    ),
    % The server answers before it runs; if it dies first, so does the wait.
    receive
        {ok, Ref, ServerPID} ->
            erlang:demonitor(MonRef, [flush]),
            ServerPID;
        {error, Ref, Class, Reason, Stacktrace} ->
            erlang:demonitor(MonRef, [flush]),
            erlang:raise(Class, Reason, Stacktrace);
        {'DOWN', MonRef, process, Server, Why} ->
            erlang:error({scheduler_server_failed_to_start, ProcID, Why})
    end.

%% @doc Write the message index rows of the last `?MAX_BATCH' assignments,
%% up to and including the latest, again.
repair_index(ProcID, Latest, LatestAssignment, Opts) ->
    lists:foreach(
        fun(Slot) ->
            Read =
                case Slot of
                    Latest -> {ok, LatestAssignment};
                    _ -> dev_scheduler_cache:read(ProcID, Slot, Opts)
                end,
            case Read of
                {ok, Assignment} ->
                    ok = dev_scheduler_cache:write_message_slot(
                        ProcID,
                        dev_scheduler_cache:signature_ids(
                            hb_maps:get(<<"body">>, Assignment, #{}, Opts), Opts),
                        Slot, Opts);
                not_found -> ok
            end
        end,
        lists:seq(max(0, Latest - ?MAX_BATCH + 1), Latest)
    ),
    dev_scheduler_cache:flush(Opts).

%% @doc The keys this node holds that the process's definition names as its
%% scheduler, in the definition's order. They are looked up among the node's
%% own identities as well as the caller's: `hb_opts:as/2' adds the node's
%% only when the caller carries no wallet, and a server woken by an uploader
%% (`dev_scheduler_uploader:wake/2') carries the node's wallet and no
%% identities. Such servers found no key, signed nothing, and archived with
%% the node's key: public's YAP and WIN, 2026-11-29 to 11-30.
commitment_wallets(ProcMsg, Opts) ->
    SchedulerVal =
        hb_ao:get_first(
            [
                {ProcMsg, <<"scheduler">>},
                {ProcMsg, <<"scheduler-location">>}
            ],
            [],
            Opts
        ),
    Held = with_node_identities(Opts),
    lists:filtermap(
        fun(Scheduler) ->
            case hb_opts:as(Scheduler, Held) of
                {ok, SchedulerOpts} ->
                    case hb_opts:get(priv_wallet, not_found, SchedulerOpts) of
                        not_found -> false;
                        Wallet -> {true, Wallet}
                    end;
                _ ->
                    false
            end
        end,
        dev_scheduler:parse_schedulers(SchedulerVal)
    ).

%% The node's identities, its own wallet among them (`hb_opts:identities/1'),
%% beside the caller's.
with_node_identities(Opts) ->
    Node = hb_opts:identities(hb_http_server:get_opts(Opts)),
    Opts#{ <<"identities">> => maps:merge(Node, hb_opts:get(identities, #{}, Opts)) }.

%% @doc Returns the commitment specification which should be used to commit
%% assignments for a process.
commitment_spec(Proc, Opts) ->
    Default =
        hb_opts:get(
            scheduler_default_commitment_spec,
            <<"ans104@1.0">>,
            Opts
        ),
    case
        hb_ao:get(
            <<"scheduler-commitment-spec">>,
            {as, <<"message@1.0">>, Proc},
            Default,
            Opts
        )
    of
        Spec when is_binary(Spec) -> Spec;
        _ -> Default
    end.

%% @doc The keys that sign a process's assignments, and the codec they sign
%% with. A key the codec cannot carry stops the server before it assigns
%% anything: HTTP message signatures here are RSA only, so a scheduler key of
%% another type (`scheduler-key-type') signs ANS-104 items. So does holding
%% none of the keys the definition names: a slot nobody signed is a slot no
%% follower can verify.
signing(Proc, Opts) ->
    Spec = commitment_spec(Proc, Opts),
    case commitment_wallets(Proc, Opts) of
        [] -> throw(scheduler_holds_no_named_key);
        Wallets ->
            case [ Type || #{ <<"type">> := Type } <- Wallets, not can_sign(Spec, Type) ] of
                [] -> {Wallets, Spec};
                Types -> throw({scheduler_key_cannot_sign, {codec, Spec}, {key_types, Types}})
            end
    end.

can_sign(<<"ans104@1.0">>, _Type) -> true;
can_sign(_Spec, ?RSA_SIGN_TYPE) -> true;
can_sign(_Spec, _Type) -> false.

%% @doc Options that sign as the process's scheduler: its first commitment
%% key, the one its assignments carry. The uploads it signs are paid for by
%% `scheduler-upload-paid-by', the node's own key by default
%% (`dev_scheduler_uploader:paid_by/1'): a scheduling key of its own
%% (`scheduler-key-type') holds no upload credit.
signer_opts([Wallet | _], Opts) ->
    Opts#{
        <<"priv-wallet">> => Wallet,
        <<"scheduler-upload-paid-by">> =>
            hb_opts:get(scheduler_upload_paid_by, hb_opts:address(Opts), Opts)
    }.

%% @doc Call the appropriate scheduling server to assign a message.
schedule(AOProcID, Message) when is_binary(AOProcID) ->
    schedule(dev_scheduler_registry:find(AOProcID), Message);
schedule(ErlangProcID, Message) ->
    ?event(
        {scheduling_message,
            {proc_id, ErlangProcID},
            {message, Message},
            {is_alive, is_process_alive(ErlangProcID)}
        }
    ),
    AbortTime = scheduler_time() + ?DEFAULT_TIMEOUT,
    ErlangProcID ! {schedule, Message, self(), AbortTime},
    receive
        {scheduled, Message, Assignment} ->
            Assignment;
        {refused, Message, Error} ->
            {error, Error}
    after ?DEFAULT_TIMEOUT ->
        throw({scheduler_timeout, {proc_id, ErlangProcID}, {message, Message}})
    end.

%% @doc Get the current slot from the scheduling server.
info(ProcID) ->
    ?event({getting_info, {proc_id, ProcID}}),
    ProcID ! {info, self()},
    receive {info, Info} -> Info end.

stop(ProcID) ->
    ?event({stopping_scheduling_server, {proc_id, ProcID}}),
    ProcID ! stop.

%% @doc Stop the server and release its registry name.
stop_server(State = #{id := ProcID, opts := Opts}) ->
    ?event({stopping_scheduling_server, {proc_id, maps:get(id, State)}}),
            drain_inflight(State),
            % Nothing may be written for this server once it is gone. The
            % uploader's next server carries on from its stored cursor.
            lists:foreach(
                fun(Pid) when is_pid(Pid) -> unlink(Pid), exit(Pid, kill);
                   (_) -> ok
                end,
                [maps:get(appender, State), maps:get(uploader, State, undefined)]
            ),
    Name = dev_scheduler_registry:name(ProcID, Opts),
    case hb_name:lookup(Name) of
        Pid when Pid =:= self() -> hb_name:unregister(Name);
        _ -> ok
    end,
    ?event({stopping_scheduler_server, {proc_id, ProcID}}),
    ok.

%% @doc The main loop of the server. Waits for messages to assign. Requests
%% already queued when one arrives are assigned with it, as one batch (see
%% `assign_batch/2'); the server never waits for a batch to fill, nor for a
%% batch's flush: it goes on assigning while the store makes the batches
%% durable, and confirms each one when its flush returns (`flushed/3').
server(State) ->
    receive
        {schedule, Message, Reply, AbortTime} ->
            Requests =
                [{Message, Reply, AbortTime} | queued(?MAX_BATCH - 1)],
            server(assign_batch(State, Requests));
        {flushed, Ref, Result} ->
            server(flushed(State, Ref, Result));
        {info, Reply} ->
            Reply ! {info, State},
            server(State);
        fingerprint ->
            % The process joined the archived set while this server ran
            % (`dev_scheduler_uploader:wake/2').
            server(with_uploader(State));
        compute_head ->
            % Its newest assigned slot may never have been computed: the
            % node went down between the assignment and its compute
            % (`dev_scheduler_uploader:resume/1').
            server(compute_head(State));
        {fingerprint_flush, Within} ->
            % A push another node must verify waits on this process's next
            % window: its uploader posts it within `Within' ms instead of at
            % the fingerprint latency (`dev_scheduler:fingerprint_join/3').
            State2 = with_uploader(State),
            case maps:get(uploader, State2, undefined) of
                Uploader when is_pid(Uploader) -> Uploader ! {flush_within, Within};
                _ -> ok
            end,
            server(State2);
        stop ->
            stop_server(State)
    after maps:get(max_idle, State) ->
        case maps:get(uploader, State, undefined) of
            undefined -> stop_server(State);
            _ ->
                case dev_scheduler_uploader:cursor(maps:get(id, State), maps:get(opts, State))
                        >= maps:get(current, State) of
                    true -> stop_server(State);
                    false -> server(State)
                end
        end
    end.

%% @doc Start the process's uploader, if the node publishes and the process
%% is in an upload mode and has none yet. Its windows are signed by the key
%% that signs the assignments: a follower finds them on Arweave by that
%% owner. It is told the durable slot; the slots up to `current' were
%% assigned without it, and it scans them for their senders.
with_uploader(State = #{ uploader := undefined, id := ProcID, opts := Opts }) ->
    case hb_opts:get(scheduler_publish_remote, true, Opts) of
        false -> State;
        _ ->
            #{ wallets := Wallets, current := Current } = State,
            case dev_scheduler_uploader:start(ProcID, Current,
                    signer_opts(Wallets, Opts), Opts) of
                undefined -> State;
                Uploader ->
                    Uploader !
                        {durable, min(Current, dev_scheduler_cache:durable(ProcID)), none},
                    State#{ uploader := Uploader }
            end
    end;
with_uploader(State) -> State.

%% The sender this message makes join the archived set: `[D]' the first time
%% this server, while it uploads, assigns a message from local process D,
%% else `[]'. A follower of this process checks D's schedule (rule 3 of
%% `dev_scheduler_follower'), so D must be archived too. `commit/3' marks D
%% in the slot's own write and wakes its server; this is a map lookup.
joins(State = #{ uploader := Uploader, joined := Joined, opts := Opts }, Message)
        when is_pid(Uploader) ->
    case dev_scheduler_uploader:origin(dev_scheduler_admission:keys(Message, Opts), Opts) of
        none -> {[], State};
        D ->
            case is_map_key(D, Joined) orelse D =:= hb_util:human_id(maps:get(id, State)) of
                true -> {[], State};
                false -> {[D], State#{ joined := Joined#{ D => true } }}
            end
    end;
joins(State, _Message) -> {[], State}.

%% @doc Before stopping, confirm the batches whose flushes are under way.
drain_inflight(#{ flushing := Flushing }) when map_size(Flushing) == 0 -> ok;
drain_inflight(State) ->
    receive {flushed, Ref, Result} -> drain_inflight(flushed(State, Ref, Result))
    after ?DEFAULT_TIMEOUT -> ok
    end.

%% @doc A batch's flush returned. A flush makes durable every write made before
%% it was asked for, so the batch and every batch before it are durable: set
%% the durable slot, then confirm them, oldest first, each in slot order. A
%% flush for a batch already confirmed this way changes nothing. If a flush
%% fails, nobody still waiting is answered, not even a refusal, and the server
%% stops: the batches may be on disk all the same (a commit whose sync then
%% failed), so the slot counter cannot be moved back, and the next request
%% starts a server from what the store holds. A failure reported for a batch
%% that a later flush has already confirmed changes nothing: that flush made
%% it durable.
flushed(State = #{ flushing := Flushing }, Ref, {error, Reason}) ->
    case is_map_key(Ref, Flushing) of
        true ->
            ?event(error, {scheduler_flush_failed, {reason, Reason}}),
            exit({scheduler_flush_failed, Reason});
        false ->
            ?event(warning, {scheduler_flush_failed_after_confirmed, {reason, Reason}}),
            State
    end;
flushed(State = #{ inflight := Inflight, flushing := Flushing }, Ref, ok) ->
    case maps:find(Ref, Flushing) of
        error -> State;
        {ok, Seq} ->
            {Done, Rest, Flushing1} = take_through(Seq, Inflight, Flushing, []),
            {_, _, Slot, _, _} = lists:last(Done),
            ok = dev_scheduler_cache:set_durable(maps:get(id, State), Slot),
            hb_msg_trace:durable(hb_util:human_id(maps:get(id, State)), Slot),
            lists:foreach(
                fun({_, _, _, Written, _}) ->
                    lists:foreach(
                        fun({refused, Reply, Message, Error}) ->
                               Reply ! {refused, Message, Error};
                           ({Reply, Message, Assignment}) ->
                               % Durable now: a reader as of a later stamp
                               % reads it (`settled/2'), and it is confirmed.
                               ok = settled(Assignment, maps:get(opts, State)),
                               confirm(Reply, Message, Assignment, State)
                        end,
                        lists:reverse(Written)
                    )
                end,
                Done
            ),
            Unwritten =
                maps:without(
                    lists:append([ IDs || {_, _, _, _, IDs} <- Done ]),
                    maps:get(unwritten, State)),
            compute_on_schedule(
                State#{ inflight := Rest, flushing := Flushing1, unwritten := Unwritten },
                Slot)
    end.

%% @doc The in-flight batches up to and including batch `Seq', oldest first,
%% taken off the queue and out of the flush map.
take_through(Seq, Inflight, Flushing, Acc) ->
    case queue:out(Inflight) of
        {{value, Batch = {S, Ref, _, _, _}}, Rest} when S =< Seq ->
            take_through(Seq, Rest, maps:remove(Ref, Flushing), [Batch | Acc]);
        _ ->
            {lists:reverse(Acc), Inflight, Flushing}
    end.

%% @doc A slot this node assigns is computed promptly, whoever scheduled it:
%% otherwise a process nobody pushes or computes (PUSD, a token, a vault)
%% sits at its last computed slot, and `/now', served from the cache, trails
%% its schedule until somebody asks for a slot. One follower per process asks
%% for the newest assigned slot, through the process's worker like any
%% compute; slots assigned while it waits fold into one request, and a slot
%% already computed (by a push, say) is a cache hit. It never computes
%% anything a reader would not, and never twice.
%%
%% The slots it computes are delivered like any other: the process's
%% deliverer sends every stored slot's outbox, whoever computed it
%% (`lib_process_delivery'). So it no longer waits for a push-carrying compute
%% to win the race: `process-compute-on-schedule-ms' defaults to 0.
%% `process-compute-on-schedule' false turns it off.
%% It is told a slot once it is durable: nothing may compute one before.
compute_on_schedule(State = #{ opts := Opts }, Slot) ->
    Enabled =
        hb_util:atom(hb_opts:get(<<"process-compute-on-schedule">>, true, Opts))
            =/= false,
    case Enabled andalso workers(Opts) of
        false -> State;
        true ->
            #{ follower := Follower } = State1 = with_follower(State),
            Follower ! {compute, Slot},
            State1
    end.

%% @doc Every slot this node assigned is computed, and its outbox pushed,
%% without anyone reading the process: a server that starts, or is told after
%% a restart, asks for its newest assigned slot as a new one does
%% (`compute_on_schedule/2'). A slot already computed is a cache hit. A slot
%% assigned before the node went down and not computed waited, with every
%% cross-node chain behind it, until a stranger read the process.
compute_head(State = #{ current := Current, id := ProcID, opts := Opts })
        when is_integer(Current), Current >= 0 ->
    case dev_scheduler_policy:retired(ProcID, Opts) of
        true -> State;
        false -> compute_on_schedule(State, Current)
    end;
compute_head(State) -> State.

with_follower(State = #{ follower := Pid }) when is_pid(Pid) ->
    case is_process_alive(Pid) of
        true -> State;
        false -> with_follower(maps:remove(follower, State))
    end;
with_follower(State = #{ proc := Proc, opts := Opts }) ->
    ServerID = get(server_id),
    Server = self(),
    Follower =
        spawn(fun() ->
            put(server_id, ServerID),
            erlang:monitor(process, Server),
            follow(Proc, follower_opts(Opts))
        end),
    State#{ follower => Follower }.

follow(Proc, Opts) ->
    receive
        {compute, Slot} ->
            timer:sleep(hb_util:int(
                hb_opts:get(<<"process-compute-on-schedule-ms">>, 0, Opts))),
            Target = newest_requested(Slot),
            try
                hb_ao:resolve(
                    Proc,
                    #{ <<"path">> => <<"compute">>, <<"slot">> => Target },
                    Opts#{ <<"cache-control">> => [<<"no-store">>] }
                )
            catch Class:Reason ->
                ?event(warning, {compute_on_schedule_failed,
                    {slot, Target}, {class, Class}, {reason, Reason}})
            end,
            follow(Proc, Opts);
        {'DOWN', _, process, _, _} ->
            ok
    end.

%% The scheduler runs nested inside a resolution, so `hb_ao' has stripped
%% `spawn-worker' from its options: ask for the process's worker again, as a
%% push does, or every follow-up compute would restore the process anew.
%% Without workers every follow-up compute would restore the process from
%% its last checkpoint, so a node without them has no follower.
%% The follower discards the state it asks for, so it never names it either:
%% with `hashpath => update' its resolution hashed the whole returned state
%% for a hashpath nobody reads, about once a second for every busy process
%% (`worker_slot_does_not_hash_state_test_').
%% Nor `await-inprogress': a scheduler started by a nested resolution (a
%% delivery into the process, the commonest way a process is reached after
%% a restart) has it false, and with it false `hb_persistent' never groups
%% the follower's compute, so the worker is never started and every slot was
%% computed in the follower from the newest stored snapshot, replaying every
%% slot since: a lab process reached only by deliveries executed 35,436
%% slots for 201 after a restart; a Paralith lobby, ~70 a second.
%% Nor a WORKER's options: a server started by another process's deliverer
%% may carry them (`hb_persistent:outside_worker/1').
follower_opts(Opts) ->
    (hb_persistent:outside_worker(Opts))#{ <<"spawn-worker">> => true, <<"hashpath">> => ignore,
        <<"await-inprogress">> => <<"named">>,
        % It discards the state: the worker answers it with the slot alone
        % (`dev_process_worker:answer/3').
        <<"process-compute-wants">> => <<"slot">> }.

workers(Opts) ->
    hb_opts:get(<<"process-workers">>, false, Opts) == true orelse
        hb_opts:get(<<"process-worker-spawn">>, false, Opts) == true.

newest_requested(Slot) ->
    receive {compute, Next} -> newest_requested(max(Slot, Next))
    after 0 -> Slot
    end.

%% @doc The schedule requests already in the mailbox, oldest first, at most
%% `N'. Never waits.
queued(0) -> [];
queued(N) ->
    receive
        {schedule, Message, Reply, AbortTime} ->
            [{Message, Reply, AbortTime} | queued(N - 1)]
    after 0 -> []
    end.

%% @doc Assign a batch of requests in arrival order. Each one is built, signed
%% and written as before; then ONE flush is started for the batch, and the
%% server moves on. Only when that flush returns is each client told its
%% slot, in slot order (`flushed/3'): a confirmation never precedes the flush
%% of its assignment. A request that fails is skipped and keeps no slot.
%% In `aggressive' mode a client is told before the write, so there is nothing
%% to batch: each request goes the old way.
assign_batch(State = #{ mode := aggressive, current := Before }, Requests) ->
    After =
        lists:foldl(
            fun({Message, Reply, AbortTime}, S) ->
                case too_old(AbortTime) of
                    true -> S;
                    false -> assign(S, Message, Reply)
                end
            end,
            State,
            Requests
        ),
    case maps:get(current, After) of
        Before -> After;
        Now -> compute_on_schedule(After, Now)
    end;
assign_batch(State = #{ current := First, opts := Opts, unwritten := Unwritten }, Requests) ->
    % The batch's assignments are built and signed here, in slot order; the
    % appender encodes and writes them after the batch ends (`commit/3'), so
    % only signing is on this serial path. Nothing of this batch, nor of one
    % still in flight, can be read back before its write, so a message
    % assigned in either is found in `Pending', which starts as `unwritten'.
    {Assigned, Written, Pending, Writes} =
        lists:foldl(
            fun({Message, Reply, AbortTime}, {S, Acc, Pending, Ws}) ->
                case too_old(AbortTime) of
                    true -> {S, Acc, Pending, Ws};
                    false ->
                        try new_assignment(S, Message, First, Pending) of
                            {refused, Error} ->
                                {S, [{refused, Reply, Message, Error} | Acc],
                                    Pending, Ws};
                            {S2, Assignment, Pending2, Write} ->
                                % Queued when the client asked:
                                % its deadline less the timeout.
                                hb_msg_trace:scheduled(Assignment,
                                    {Message, AbortTime - ?DEFAULT_TIMEOUT}),
                                {S2, [{Reply, Message, Assignment} | Acc],
                                    Pending2, [Write | Ws]}
                        catch
                            _Class:Reason:Stack ->
                                ?event({error_scheduling,
                                    {reason, Reason}, {trace, Stack}}),
                                {S, Acc, Pending, Ws}
                        end
                end
            end,
            {State, [], Unwritten, []},
            Requests
        ),
    Commit = fun() -> commit(maps:get(id, State), lists:reverse(Writes), Opts) end,
    case Written of
        [] -> Assigned;
        _ ->
            % The appender writes the batch, then starts its flush; a refused
            % write is a failed flush: nobody is answered and the server
            % stops (`flushed/3'). A refusal can name a slot of this batch or
            % of one still in flight, so it waits for this batch's flush too.
            Ref = make_ref(),
            Assigned1 = #{ appender := Appender } = with_appender(Assigned),
            Appender ! {commit, Ref, Commit},
            Seq = maps:get(batches, Assigned1) + 1,
            IDs = maps:keys(maps:without(maps:keys(Unwritten), Pending)),
            Assigned1#{
                batches := Seq,
                inflight :=
                    queue:in({Seq, Ref, maps:get(current, Assigned1), Written, IDs},
                        maps:get(inflight, Assigned1)),
                flushing := (maps:get(flushing, Assigned1))#{ Ref => Seq },
                unwritten := Pending
            }
    end.

%% @doc The server's appender: it encodes and writes each batch (`commit/3'),
%% in batch order, then starts that batch's flush, which answers the server
%% (`{flushed, Ref, Result}'). The server goes on assigning meanwhile: the
%% writer call (one per batch, behind every other scheduler's) is no longer
%% on its path. A refused write is reported as the batch's failed flush, and
%% the appender writes nothing after it: a later batch on disk without an
%% earlier one would be a hole in the schedule. It is linked to the server,
%% so it never writes for a server that has died.
with_appender(State = #{ appender := Pid }) when is_pid(Pid) -> State;
with_appender(State = #{ opts := Opts }) ->
    Server = self(),
    Pid =
        spawn_link(
            fun() ->
                % Each batch's encoding and write (~2 ms an assignment) is
                % on its clients' confirmation path: ahead of the node's
                % request handlers, not behind them.
                process_flag(priority, high),
                erlang:monitor(process, Server),
                appender(Server, Opts)
            end
        ),
    State#{ appender := Pid }.

appender(Server, Opts) ->
    receive
        {commit, Ref, Commit} ->
            case (try Commit() catch Class:Reason -> {error, {Class, Reason}} end) of
                ok ->
                    dev_scheduler_cache:flush_async(Server, Ref, Opts),
                    appender(Server, Opts);
                Failure ->
                    ?event(error, {scheduler_write_failed, {reason, Failure}}),
                    Server ! {flushed, Ref, {error, {write_failed, Failure}}},
                    appender_refusing(Server)
            end;
        {'DOWN', _, process, Server, _} -> ok
    end.

appender_refusing(Server) ->
    receive
        {commit, Ref, _} ->
            Server ! {flushed, Ref, {error, earlier_write_failed}},
            appender_refusing(Server);
        {'DOWN', _, process, Server, _} -> ok
    end.

%% @doc Whether the client has already given up on a request. Such requests
%% are ignored, so that no slot is taken for a message nobody was told about.
too_old(AbortTime) ->
    case (SchedTime = scheduler_time()) > AbortTime of
        true ->
            ?event(error,
                {received_old_schedule_request,
                    {abort_time, AbortTime},
                    {sched_time, SchedTime}
                }
            ),
            true;
        false -> false
    end.

%% @doc Build and sign the next assignment; return the next state, `Pending'
%% with the message's IDs, and what `commit/3' writes for it (the assignment,
%% then its message index row). A signed message is assigned at most once
%% per process (anyone can post a public message again, and it would run
%% again): one already assigned is `{refused, Error}'. The store holds the
%% slots up to `First', where the batch began, but those of batches still in
%% flight; `Pending' holds theirs and the batch's own (ID => slot).
new_assignment(State, Message, First, Pending) ->
    Opts = maps:get(opts, State),
    ProcID = maps:get(id, State),
    {ok, OnlyAttested} =
        hb_phase_timer:time(sched_committed, fun() ->
            hb_message:with_only_committed(Message, Opts) end),
    IDs = hb_phase_timer:time(sched_ids, fun() -> message_ids(Message, OnlyAttested, Opts) end),
    case hb_phase_timer:time(sched_dedupe, fun() -> assigned(ProcID, IDs, First, Pending, Opts) end) of
        {ok, Slot, ID} -> {refused, refusal(State, Slot, ID)};
        {unavailable, Why} -> {refused, unavailable(State, Why)};
        not_found ->
            {Assignment, Built} = build_assignment(State, Message, OnlyAttested),
            {Joins, Next} = joins(Built, Message),
            NextSlot = maps:get(current, Next),
            {Next, Assignment,
                maps:merge(Pending, maps:from_keys(IDs, NextSlot)),
                {Assignment, IDs, NextSlot, Joins}}
    end.

%% @doc Write a batch's assignments, each with its message index row right
%% after it, in slot order, as one held write (`dev_scheduler_cache:hold/2':
%% a journaled store takes them in one writer call). The appender runs it.
%% `ok', or the store's refusal; a write that fails raises, which the
%% appender reports as the batch's failed flush.
%%
%% A sender a slot makes join the archived set (`joins/2') is marked in the
%% same write, so the slot is never durable without it, and its server is
%% woken (`dev_scheduler_uploader:wake/2') once the write is made, while its
%% flush is under way: off the server, which never waits for it.
commit(ProcID, Writes, Opts) ->
    {ok, Commit} =
        dev_scheduler_cache:hold(
            fun() ->
                lists:foreach(
                    fun({Assignment, IDs, Slot, Joins}) ->
                        [ ok = dev_scheduler_uploader:mark(D, Opts) || D <- Joins ],
                        % This server's own assignment, just signed, and its
                        % body, the message it verified before assigning it
                        % (`dev_scheduler:post_schedule'), cut to its
                        % committed keys: written as verified, not verified
                        % again (`hb_cache:prepare_write/2').
                        Verified =
                            [Assignment | [ B || B <- [maps:get(<<"body">>, Assignment, none)], is_map(B) ]],
                        hb_phase_timer:time(sched_write, fun() ->
                            ok = dev_scheduler_cache:write(ProcID, Assignment,
                                Opts#{ <<"cache-verified">> => Verified }),
                            ok = dev_scheduler_cache:write_message_slot(ProcID, IDs, Slot, Opts)
                        end)
                    end,
                    Writes
                ),
                ok = write_clock(Opts)
            end,
            Opts
        ),
    case Commit() of
        ok ->
            wake([ D || {_, _, _, Joins} <- Writes, D <- Joins ], Opts),
            ok;
        Refused -> Refused
    end.

wake(Joined, Opts) ->
    [ spawn(fun() -> dev_scheduler_uploader:wake(D, Opts) end) || D <- Joined ],
    ok.

%% @doc The IDs a message is assigned at most once under: its signatures,
%% and the outbox entry its admission names (`dev_scheduler_admission'), so
%% the same entry signed again is refused with its first slot.
message_ids(Message, OnlyAttested, Opts) ->
    dev_scheduler_cache:signature_ids(OnlyAttested, Opts) ++
        dev_scheduler_admission:ids(dev_scheduler_admission:keys(Message, Opts), Opts).

%% The slot of this batch, or (at or below `First') of the store, that
%% already carries one of the IDs.
assigned(ProcID, IDs, First, Pending, Opts) ->
    case [ {Slot, ID} || ID <- IDs, {ok, Slot} <- [maps:find(ID, Pending)] ] of
        [{Slot, ID} | _] -> {ok, Slot, ID};
        [] -> dev_scheduler_cache:find_assigned(ProcID, IDs, First, Opts)
    end.

refusal(State, Slot, ID) ->
    ?event(scheduling, {refused_already_assigned,
        {proc_id, maps:get(id, State)}, {slot, Slot}, {message, ID}}),
    #{
        <<"status">> => 409,
        <<"body">> => <<"Message already scheduled.">>,
        <<"process">> => hb_util:human_id(maps:get(id, State)),
        <<"message">> => ID,
        <<"slot">> => Slot
    }.

%% A message that may have been assigned in a slot the cold tier holds, while
%% the share cannot be read: it waits (503), it is never assigned twice. While
%% the history it is checked against is being fetched (`hb_store_cold:seen/4')
%% the retry is due in a second.
unavailable(State, Why) ->
    ?event(warning, {schedule_dedupe_unavailable,
        {proc_id, maps:get(id, State)}, {reason, Why}}),
    #{
        <<"status">> => 503,
        <<"retry-after">> =>
            case Why of
                {fetching, _, _, _} -> 1;
                _ -> 30
            end,
        <<"body">> => <<"Cannot check this message against the process's history now. Retry later.">>
    }.

%% @doc Answer a client whose assignment is flushed, and hand the slot to the
%% uploader if the node publishes remotely: a `remote_confirmation' client is
%% then answered by the uploader, once the slot is on its way to Arweave.
confirm(ReplyPID, Message, Assignment, State) ->
    maybe_inform_recipient(local_confirmation, ReplyPID, Message, Assignment, State),
    case maps:get(uploader, State, undefined) of
        undefined ->
            maybe_inform_recipient(
                remote_confirmation, ReplyPID, Message, Assignment, State);
        Uploader ->
            Opts = maps:get(opts, State),
            Slot = hb_util:int(hb_ao:get(<<"slot">>, Assignment, Opts)),
            Waiter =
                case maps:get(mode, State) of
                    remote_confirmation -> {ReplyPID, Message, Assignment};
                    _ -> none
                end,
            Uploader !
                case kept_keys(Assignment, State) of
                    undefined -> {durable, Slot, Waiter};
                    Keys -> {durable, Slot, Waiter, Keys}
                end,
            ok
    end.

%% The keys the slot's body and assignment were kept under
%% (`hb_item_bytes'), so the uploader takes them without reading the slot
%% back; `undefined' if either has none.
kept_keys(Assignment, State = #{ keep_item_bytes := true }) ->
    Opts = maps:get(opts, State),
    try
        {ok, BodyKey} =
            hb_item_bytes:key(hb_maps:get(<<"body">>, Assignment, #{}, Opts), Opts),
        {ok, AssignmentKey} = hb_item_bytes:key(Assignment, Opts),
        {BodyKey, AssignmentKey}
    catch _:_ -> undefined
    end;
kept_keys(_Assignment, _State) -> undefined.

%% @doc Assign a message to the next slot (`aggressive' mode).
assign(State, Message, ReplyPID) ->
    try
        do_assign(State, Message, ReplyPID)
    catch
        _Class:Reason:Stack ->
            ?event({error_scheduling, {reason, Reason}, {trace, Stack}}),
            State
    end.

%% @doc Tell the client first, then write the assignment in the background.
do_assign(State, Message, ReplyPID) ->
    Opts = maps:get(opts, State),
    ProcID = maps:get(id, State),
    {ok, OnlyAttested} = hb_message:with_only_committed(Message, Opts),
    IDs = message_ids(Message, OnlyAttested, Opts),
    case dev_scheduler_cache:find_assigned(
            ProcID, IDs, maps:get(current, State), Opts) of
        {ok, Slot, ID} ->
            ReplyPID ! {refused, Message, refusal(State, Slot, ID)},
            State;
        {unavailable, Why} ->
            ReplyPID ! {refused, Message, unavailable(State, Why)},
            State;
        not_found -> do_assign(State, Message, OnlyAttested, IDs, ReplyPID)
    end.
do_assign(State, Message, OnlyAttested, IDs, ReplyPID) ->
    Opts = maps:get(opts, State),
    {Assignment, Built} = build_assignment(State, Message, OnlyAttested),
    {Joins, Next} = joins(Built, Message),
    spawn(
        fun() ->
            maybe_inform_recipient(aggressive, ReplyPID, Message, Assignment, State),
            [ ok = dev_scheduler_uploader:mark(D, Opts) || D <- Joins ],
            ok = dev_scheduler_cache:write(maps:get(id, State), Assignment, Opts),
            ok = write_clock(Opts),
            ok = dev_scheduler_cache:write_message_slot(
                maps:get(id, State), IDs, maps:get(current, Next), Opts),
            ok = wake(Joins, Opts),
            ok = dev_scheduler_cache:flush(Opts),
            ok = settled(Assignment, Opts),
            confirm(ReplyPID, Message, Assignment, State)
        end
    ),
    Next.

%% @doc Generate and sign the assignment for the next slot, and the state that
%% follows it.
build_assignment(State, Message, OnlyAttested) ->
    % Only the committed keys of the message are in the assignment.
    Opts = maps:get(opts, State),
    % Generate parameters for the assignment message and commit to it.
    BaseStateHashpath = base_state(State),
    NextSlot = maps:get(current, State) + 1,
    {Timestamp, Height, Hash} = ar_timestamp:get(),
    Assignment =
        hb_phase_timer:time(sched_sign, fun() -> commit_assignment(
            % The door's admission (`admit-*'), if any: signed with the rest,
            % so the process reads it as its own scheduler's word.
            (dev_scheduler_admission:keys(Message, Opts))#{
                % A slot computes the assignment on the process's state; the
                % path of the message in its `body' is the execution device's.
                <<"path">> => <<"compute">>,
                <<"data-protocol">> => <<"ao">>,
                <<"variant">> => <<"ao.N.1">>,
                <<"process">> => hb_util:id(maps:get(id, State)),
                <<"epoch">> => <<"0">>,
                <<"slot">> => NextSlot,
                <<"block-height">> => Height,
                <<"block-hash">> => Hash,
                <<"block-timestamp">> => Timestamp,
                % Note: Local time on the SU, not Arweave, and later than
                % every assignment this scheduler stamped before
                % (`assignment_time/1').
                <<"timestamp">> => assignment_time(hb_util:human_id(maps:get(id, State)), Opts),
                <<"base-hashpath">> => BaseStateHashpath,
                <<"body">> => OnlyAttested,
                <<"type">> => <<"Assignment">>
            },
            State
        ) end),
    hb_phase_timer:time(sched_event, fun() -> ?event(scheduling,
        {assigned,
            {proc_id, maps:get(id, State)},
            {slot, NextSlot},
            {assignment, hb_message:id(Assignment, all)}
        }
    ) end),
    {
        Assignment,
        State#{
            current := NextSlot,
            base_state_hashpath :=
                hb_phase_timer:time(sched_hashpath, fun() ->
                    next_hashpath(BaseStateHashpath, Assignment, State) end)
        }
    }.

%% @doc Commit to the assignment using all of our appropriate wallets.
commit_assignment(BaseAssignment, State) ->
    Wallets = maps:get(wallets, State),
    % Signing writes the nested messages it links (the body) to the first
    % store of its options. Give it the scheduler's store, where the
    % assignment and its body are written next anyway, so no copy of the
    % body lands in the node's store (the irreplaceable store, when one is
    % set, is the scheduler's). Packed (`dev_scheduler_cache:write/3'), the
    % body is written inside the assignment's own row: signing writes
    % nothing then.
    RawOpts = maps:get(opts, State),
    Opts =
        RawOpts#{
            <<"store">> =>
                hb_opts:get(
                    scheduler_store,
                    hb_opts:get(store, no_viable_store, RawOpts),
                    RawOpts
                ),
            <<"cache-pack">> =>
                hb_opts:get(<<"scheduler-pack-messages">>, true, RawOpts) =/= false,
            % The uploader of an archived process posts the assignment as
            % the bytes signed here (`hb_item_bytes'), not rebuilt from the
            % store.
            keep_item_bytes => maps:get(keep_item_bytes, State, false)
        },
    CommittmentSpec = maps:get(committment_spec, State),
    lists:foldr(
        fun(Wallet, Assignment) ->
            hb_message:commit(
                Assignment,
                Opts#{ <<"priv-wallet">> => Wallet },
                CommittmentSpec
            )
        end,
        BaseAssignment,
        Wallets
    ).

%% @doc The node's scheduling mode as an atom. Options set in code carry the
%% atom, but a JSON or flat config file delivers the same value as a binary,
%% and the confirmation branches below compare against atoms: a binary matched
%% none of them, so no client was ever told its message had been scheduled and
%% every request timed out. An unknown value is refused here instead of
%% failing the same silent way.
mode(Opts, Default) ->
    case hb_opts:get(scheduling_mode, Default, Opts) of
        Mode when is_atom(Mode) -> Mode;
        <<"aggressive">> -> aggressive;
        <<"local_confirmation">> -> local_confirmation;
        <<"local-confirmation">> -> local_confirmation;
        <<"remote_confirmation">> -> remote_confirmation;
        <<"remote-confirmation">> -> remote_confirmation;
        <<"disabled">> -> disabled;
        Other -> throw({unknown_scheduling_mode, Other})
    end.

%% @doc Potentially inform the caller that the assignment has been scheduled.
%% The main assignment loop calls this function repeatedly at different stages
%% of the assignment process. The scheduling mode determines which stages
%% trigger an update.
maybe_inform_recipient(Mode, ReplyPID, Message, Assignment, State) ->
    case maps:get(mode, State) of
        Mode -> ReplyPID ! {scheduled, Message, Assignment};
        _ -> ok
    end.

%% @doc Find the hashpath of the base state upon which a new assignment should
%% be applied.
base_state(S = #{ base_state_hashpath := undefined }) ->
    hb_util:id(maps:get(id, S));
base_state(#{ base_state_hashpath := BaseStateHashpath }) ->
    BaseStateHashpath.

%% @doc Generate the next hashpath for a new assignment.
next_hashpath(
        BaseStateHashpath,
        NewAssignment,
        #{ hashpath_alg := HashpathAlg, opts := Opts }
    ) ->
    hb_path:hashpath(
        BaseStateHashpath,
        hb_message:id(NewAssignment, all, Opts),
        HashpathAlg,
        Opts
    ).

%% @doc Return the current time in milliseconds.
scheduler_time() ->
    erlang:system_time(millisecond).

%%% The assignment clock.
%%%
%%% Every assignment this node's scheduler stamps, of any process, is stamped
%%% later than the one before: `max(previous + 1, wall clock)'. A process that
%%% reads another while it computes a slot reads it as of its own stamp
%%% (`lib_process_asof'), so on one scheduler a slot assigned after the reader
%%% is never read by it, and every node can tell, from the two schedules,
%%% exactly what the reader read. The newest stamp is written beside the
%%% assignments, and the clock starts from it (and from each process's last
%%% assignment, as its server starts), so a restart never stamps below it.
-define(CLOCK, {?MODULE, assignment_clock}).
-define(CLOCK_KEY, <<"~scheduler@1.0/assignment-clock">>).
%% Stamps given and not yet durable: `{Stamp, ProcID, Server}'. A reader of
%% `ProcID' as of a later stamp waits until none is left below it
%% (`lib_process_asof'), so nothing assigned before the reader is missing
%% from what it reads. A stamp leaves when its assignment is durable (its
%% batch's flush; it is confirmed to its sender only then), or, when the
%% write or flush failed and the server stopped, when `ProcID''s next server
%% starts and reads what is on disk (`forget_unsettled/1'), assigning again
%% later than all of them. No stamp is ever read past: a slot either is in
%% what a reader reads, durable, or is assigned after the reader.
%% Read by name by `lib_process_asof' (another package).
-define(UNSETTLED, dev_scheduler_server_unsettled).

assignment_time(ProcID, Opts) ->
    Ref = clock(Opts),
    Stamp = stamp(Ref, erlang:system_time(millisecond)),
    ets:insert(unsettled(), {Stamp, ProcID, self()}),
    Stamp.

stamp(Ref, Wall) ->
    Prev = atomics:get(Ref, 1),
    Next = max(Prev + 1, Wall),
    case atomics:compare_exchange(Ref, 1, Prev, Next) of
        ok -> Next;
        _ -> stamp(Ref, Wall)
    end.

%% No stamp at or below `Floor' from now on.
raise_clock(Floor, Opts) when is_integer(Floor) ->
    Ref = clock(Opts),
    raise(Ref, Floor);
raise_clock(_, _Opts) -> ok.

raise(Ref, Floor) ->
    Prev = atomics:get(Ref, 1),
    case Prev >= Floor of
        true -> ok;
        false ->
            case atomics:compare_exchange(Ref, 1, Prev, Floor) of
                ok -> ok;
                _ -> raise(Ref, Floor)
            end
    end.

clock(Opts) ->
    case persistent_term:get(?CLOCK, undefined) of
        undefined ->
            Ref = atomics:new(1, [{signed, true}]),
            Saved =
                try
                    Store = hb_opts:get(scheduler_store,
                        hb_opts:get(store, no_viable_store, Opts), Opts),
                    {ok, Bin} = hb_store:read(Store,
                        #{ <<"read">> => ?CLOCK_KEY, <<"exact">> => true }, Opts),
                    binary_to_integer(Bin)
                catch _:_ -> 0
                end,
            atomics:put(Ref, 1, Saved),
            % One clock per node, whoever asked first.
            case persistent_term:get(?CLOCK, undefined) of
                undefined -> persistent_term:put(?CLOCK, Ref), Ref;
                Other -> Other
            end;
        Ref -> Ref
    end.

%% The newest stamp, written with the assignments.
write_clock(Opts) ->
    try
        Store = hb_opts:get(scheduler_store,
            hb_opts:get(store, no_viable_store, Opts), Opts),
        ok = hb_store:write(Store,
            #{ ?CLOCK_KEY => integer_to_binary(atomics:get(clock(Opts), 1)) }, Opts)
    catch Class:Reason ->
        ?event(warning, {assignment_clock_not_written, {Class, Reason}}),
        ok
    end.

%% The stamps a dead server of `ProcID' gave and never wrote: none of them
%% will be. Its next server assigns from what is on disk, later than all of
%% them (the clock is node-wide).
forget_unsettled(ProcID) ->
    ets:match_delete(unsettled(), {'_', ProcID, '_'}),
    ok.

%% The assignment is written: its stamp no longer holds a reader back.
settled(Assignment, _Opts) ->
    case catch hb_util:int(maps:get(<<"timestamp">>, Assignment)) of
        Stamp when is_integer(Stamp) -> ets:delete(unsettled(), Stamp), ok;
        _ -> ok
    end.

unsettled() ->
    case ets:whereis(?UNSETTLED) of
        undefined ->
            Caller = self(),
            spawn(fun() ->
                try ets:new(?UNSETTLED, [named_table, public, set,
                        {write_concurrency, true}])
                catch error:badarg -> ok
                end,
                Caller ! {?UNSETTLED, ready},
                receive never -> ok end
            end),
            receive {?UNSETTLED, ready} -> ok after 5000 -> ok end,
            ?UNSETTLED;
        _ -> ?UNSETTLED
    end.

%%% Tests

%% @doc Every assignment is stamped later than the one before it, of any
%% process, whatever the wall clock says, and never at or below a floor the
%% clock was raised to (a process's last assignment, as its server starts).
assignment_clock_is_monotonic_test() ->
    Opts = #{ <<"store">> => [hb_test_utils:test_store()] },
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Stamps = [ assignment_time(P, Opts) || _ <- lists:seq(1, 1000) ],
    ?assertEqual(Stamps, lists:usort(Stamps)),
    Far = lists:last(Stamps) + 10000000,
    ok = raise_clock(Far, Opts),
    ?assert(assignment_time(P, Opts) > Far),
    [ ok = settled(#{ <<"timestamp">> => S }, Opts) || S <- Stamps ].

%% @doc A stamp stays until its assignment is written, whatever happens to
%% the batch around it, so a reader never reads past an assignment a sender
%% was or will be told of; a refused write takes its stamps with it, and a
%% new server of the process forgets what a dead one never wrote.
unsettled_stamps_are_never_read_past_test() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Opts = #{ <<"store">> => [Store] },
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    S1 = assignment_time(P, Opts),
    S2 = assignment_time(P, Opts),
    ?assertMatch([{S1, P, _}], ets:lookup(?UNSETTLED, S1)),
    % Durable: gone.
    ok = settled(#{ <<"timestamp">> => S1 }, Opts),
    ?assertEqual([], ets:lookup(?UNSETTLED, S1)),
    % Not durable: held, whatever else happens
    % (`failed_flush_holds_its_stamps_until_restart_test_').
    ?assertMatch([_], ets:lookup(?UNSETTLED, S2)),
    % Only the process's next server, from what is on disk, forgets them.
    S3 = assignment_time(P, Opts),
    ?assertMatch([_], ets:lookup(?UNSETTLED, S3)),
    ok = forget_unsettled(P),
    ?assertEqual([], ets:lookup(?UNSETTLED, S3)),
    ?assert(assignment_time(P, Opts) > S3).

%% @doc Test the basic functionality of the server.
new_proc_test() ->
    Wallet = ar_wallet:new(),
    SignedItem = hb_message:commit(
        #{ <<"data">> => <<"test">>, <<"random-key">> => rand:uniform(10000),
           <<"scheduler">> => node_address() },
        #{ <<"priv-wallet">> => Wallet }
    ),
    SignedItem2 = hb_message:commit(
        #{ <<"data">> => <<"test2">> },
        #{ <<"priv-wallet">> => Wallet }
    ),
    SignedItem3 = hb_message:commit(
        #{
            <<"data">> => <<"test2">>,
            <<"deep-key">> =>
                #{ <<"data">> => <<"test3">> }
        },
        #{ <<"priv-wallet">> => Wallet }
    ),
    dev_scheduler_registry:find(hb_message:id(SignedItem, all), SignedItem),
    schedule(ID = hb_message:id(SignedItem, all), SignedItem),
    schedule(ID, SignedItem2),
    schedule(ID, SignedItem3),
    ?assertMatch(
        #{ current := 2 },
        dev_scheduler_server:info(dev_scheduler_registry:find(ID))
    ).

%% The address of the key a server started with the node's options holds: a
%% process names its scheduler, and a server that holds none of the keys
%% named signs nothing and so starts nothing (`signing/2').
node_address() -> hb_util:human_id(ar_wallet:to_address(hb:wallet())).

benchmark_test() ->
    BenchTime = 1,
    Wallet = hb:wallet(),
    Opts = #{ <<"priv-wallet">> => Wallet },
    SignedItem = hb_message:commit(
        #{ <<"data">> => <<"test">>, <<"random-key">> => rand:uniform(10000),
           <<"scheduler">> => node_address() },
        Opts
    ),
    ID = hb_message:id(SignedItem, all, Opts),
    dev_scheduler_registry:find(ID, SignedItem, Opts),
    ?event({benchmark_start, ?MODULE}),
    Iterations = hb_test_utils:benchmark(
        fun(X) ->
            MsgX = #{
                <<"path">> => <<"Schedule">>,
                <<"method">> => <<"POST">>,
                <<"body">> =>
                    #{
                        <<"type">> => <<"Message">>,
                        <<"test-val">> => X
                    }
            },
            schedule(ID, MsgX)
        end,
        BenchTime
    ),
    hb_format:eunit_print(
        "Scheduled ~p messages in ~p seconds (~.2f msg/s)",
        [Iterations, BenchTime, Iterations / BenchTime]
    ),
    ?assertMatch(
        #{ current := X } when X == Iterations - 1,
        dev_scheduler_server:info(dev_scheduler_registry:find(ID))
    ),
    ?assert(Iterations > 30).

mode_test() ->
    ?assertEqual(aggressive, mode(#{ <<"scheduling-mode">> => aggressive }, x)),
    ?assertEqual(aggressive, mode(#{ <<"scheduling-mode">> => <<"aggressive">> }, x)),
    ?assertEqual(
        local_confirmation,
        mode(#{ <<"scheduling-mode">> => <<"local_confirmation">> }, x)
    ),
    ?assertEqual(disabled, mode(#{ <<"scheduling-mode">> => <<"disabled">> }, x)),
    ?assertThrow(
        {unknown_scheduling_mode, <<"fast">>},
        mode(#{ <<"scheduling-mode">> => <<"fast">> }, x)
    ).

%% @doc Concurrent starts for one process leave exactly one scheduler: every
%% caller gets the same server, the definition is written once, and
%% concurrent schedules get unique, consecutive slots.
concurrent_start_one_server_test_() ->
    {timeout, 90, fun() ->
        Wallet = hb:wallet(),
        Store = hb_test_utils:test_store(hb_store_lmdb, <<"sched-race">>),
        Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store],
                  <<"scheduling-mode">> => local_confirmation },
        ok = hb_store:start([Store], #{}, Opts),
        Address = hb_util:human_id(ar_wallet:to_address(Wallet)),
        Proc = hb_message:commit(#{
            <<"device">> => <<"process@1.0">>, <<"type">> => <<"Process">>,
            <<"scheduler-device">> => <<"scheduler@1.0">>,
            <<"scheduler-location">> => Address,
            <<"test-random-seed">> => rand:uniform(1 bsl 40) }, Opts),
        ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
        {module, CacheMod} = erlang:fun_info(fun dev_scheduler_cache:write_spawn/2, module),
        Parent = self(),
        Counter = spawn(fun() -> count_calls(0, Parent) end),
        erlang:trace_pattern({CacheMod, write_spawn, 2}, true, [global]),
        erlang:trace(all, true, [call, {tracer, Counter}]),
        Servers0 = count_servers(),
        N = 20,
        [ spawn(fun() -> Parent ! {started, catch start(ProcID, Proc, Opts)} end)
        || _ <- lists:seq(1, N) ],
        Pids = [ receive {started, P} -> P after 30000 -> timeout end
               || _ <- lists:seq(1, N) ],
        timer:sleep(1000),
        erlang:trace(all, false, [call]),
        erlang:trace_pattern({CacheMod, write_spawn, 2}, false, [global]),
        Counter ! {count, self()},
        Writes = receive {calls, C} -> C after 5000 -> timeout end,
        Servers = count_servers() - Servers0,
        ?assertMatch([Pid] when is_pid(Pid), lists:usort(Pids)),
        ?assertEqual(1, Servers),
        ?assertEqual(1, Writes),
        M = 30,
        [ spawn(fun() ->
              Msg = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts),
              A = schedule(hd(Pids), Msg),
              Parent ! {slot, hb_util:int(hb_ao:get(<<"slot">>, A, Opts))}
          end)
        || I <- lists:seq(1, M) ],
        Slots = [ receive {slot, S} -> S after 30000 -> timeout end || _ <- lists:seq(1, M) ],
        ?assertEqual(lists:seq(0, M - 1), lists:sort(Slots))
    end}.

count_servers() ->
    length([ P || P <- processes(),
                  process_info(P, current_function) == {current_function, {?MODULE, server, 1}} ]).

count_calls(N, Parent) ->
    receive
        {trace, _, call, _} -> count_calls(N + 1, Parent);
        {count, From} -> From ! {calls, N}
    end.

%%% A message is assigned at most once per process.

dedupe_setup(Tag) -> dedupe_setup(Tag, rsa).
dedupe_setup(Tag, KeyType) ->
    Wallet = hb:wallet(),
    Store = small_store(hb_test_utils:test_store(hb_store_lmdb, Tag)),
    % These tests count the store's reads: no follow-up computes.
    Opts = with_scheduler_key(KeyType,
            #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store],
              <<"scheduling-mode">> => local_confirmation,
              <<"process-compute-on-schedule">> => false }),
    ok = hb_store:start([Store], #{}, Opts),
    Proc = dedupe_proc(Opts),
    ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
    {Opts, ProcID, Proc, start(ProcID, Proc, Opts)}.

dedupe_proc(Opts) ->
    hb_message:commit(#{
        <<"device">> => <<"process@1.0">>, <<"type">> => <<"Process">>,
        <<"scheduler-device">> => <<"scheduler@1.0">>,
        <<"scheduler-location">> => test_scheduler(Opts),
        <<"test-random-seed">> => rand:uniform(1 bsl 40) }, Opts).

%% @doc Options whose scheduling key is of `KeyType': the node's own key for
%% `rsa', else a `scheduler' identity of that type signing ANS-104 items, as
%% `scheduler-key-type' sets a node up (`hb_http_server').
with_scheduler_key(rsa, Opts) -> Opts;
with_scheduler_key(KeyType, Opts) ->
    Opts#{
        <<"identities">> =>
            #{ <<"scheduler">> => #{ <<"priv-wallet">> => ar_wallet:new(KeyType) } },
        <<"scheduler-default-commitment-spec">> => <<"ans104@1.0">>
    }.

%% @doc The scheduling key of test options, and the address a test process
%% names as its scheduler.
test_scheduler_wallet(Opts) ->
    case maps:get(<<"identities">>, Opts, #{}) of
        #{ <<"scheduler">> := #{ <<"priv-wallet">> := Wallet } } -> Wallet;
        _ -> hb_opts:get(priv_wallet, x, Opts)
    end.
test_scheduler(Opts) ->
    hb_util:human_id(ar_wallet:to_address(test_scheduler_wallet(Opts))).

%% @doc An assignment is signed once, by the test scheduler, with its key's
%% type (an RSA key's HTTP message signature is `rsa-pss-sha512').
assert_signed_by_scheduler(Assignment, Opts) ->
    #{ <<"type">> := KeyType } = test_scheduler_wallet(Opts),
    Types =
        case KeyType of
            ?RSA_SIGN_TYPE -> [?RSA_SIGN_TYPE, <<"rsa-pss-sha512">>];
            _ -> [KeyType]
        end,
    Signed =
        [ T || #{ <<"type">> := T } <- hb_maps:values(
            hb_maps:get(<<"commitments">>, Assignment, #{}, Opts), Opts),
            T =/= <<"unsigned-sha256">>, T =/= <<"hmac-sha256">> ],
    ?assertMatch([T] when is_binary(T), Signed),
    ?assert(lists:member(hd(Signed), Types)),
    ?assert(hb_message:verify(Assignment, [test_scheduler(Opts)], Opts)),
    ?assertNot(hb_message:verify(Assignment, [hb_util:human_id(ar_wallet:to_address(
        ar_wallet:new(ar_tx:deserialize_sig_type(KeyType))))], Opts)).

slot_of(Assignment) -> hb_util:int(hb_ao:get(<<"slot">>, Assignment, #{})).

ids(Msg, Opts) -> dev_scheduler_cache:signature_ids(Msg, Opts).

%% @doc A test LMDB store maps 1 GiB, not the default 2 TiB: a VM's address
%% space holds about 60 of the default, and a full test run opens more.
small_store(Store) -> Store#{ <<"capacity">> => 1 bsl 30 }.

%% @doc With a scheduling key of another type than the node's (Ed25519,
%% `scheduler-key-type'), each assignment is an ANS-104 item of that key,
%% chained to the one before by `base-hashpath' exactly as an RSA one is, and
%% nothing else signs it. A process whose codec cannot carry the key (HTTP
%% message signatures are RSA only here) is refused before any slot is taken.
ed25519_scheduler_key_test_() ->
    {timeout, 60, fun() ->
        {Opts, ProcID, Proc, Server} = dedupe_setup(<<"sched-ed25519">>, ?EDDSA_KEY_TYPE),
        Msgs = [ hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts)
                 || I <- lists:seq(1, 5) ],
        #{ current := C } = info(Server),
        Slots = [ slot_of(schedule(Server, M)) || M <- Msgs ],
        ?assertEqual(lists:seq(C + 1, C + 5), Slots),
        Read = fun(S) -> {ok, A} = dev_scheduler_cache:read(ProcID, S, Opts), A end,
        [ assert_signed_by_scheduler(Read(S), Opts) || S <- Slots ],
        State = #{ hashpath_alg => hb_path:hashpath_alg(Proc, Opts), opts => Opts },
        [ ?assertEqual(
            next_hashpath(hb_ao:get(<<"base-hashpath">>, Read(S - 1), Opts), Read(S - 1), State),
            hb_ao:get(<<"base-hashpath">>, Read(S), Opts))
          || S <- tl(Slots) ],
        % The same key cannot sign an HTTP message signature.
        HttpsigOpts = Opts#{ <<"scheduler-default-commitment-spec">> => <<"httpsig@1.0">> },
        Proc2 = dedupe_proc(HttpsigOpts),
        ProcID2 = hb_util:human_id(hb_message:id(Proc2, all, HttpsigOpts)),
        ?assertThrow({scheduler_key_cannot_sign, {codec, <<"httpsig@1.0">>}, _},
            start(ProcID2, Proc2, HttpsigOpts)),
        ?assertEqual(not_found, dev_scheduler_cache:latest(ProcID2, Opts))
    end}.

%% @doc A server signs with the key the definition names whatever wallet its
%% caller carries: an uploader woke servers with the node's wallet and no
%% identities, and those signed nothing (public, 2026-11-29). Holding none
%% of the named keys, no server starts and no slot is taken.
named_key_only_test_() ->
    {timeout, 60, fun() ->
        {Opts, _, _, _} = dedupe_setup(<<"sched-named-key">>, ?EDDSA_KEY_TYPE),
        Ref = hb_util:human_id(crypto:strong_rand_bytes(32)),
        persistent_term:put({hb_http_server, node_msg, Ref}, Opts),
        Bare = maps:remove(<<"identities">>, Opts),
        try
            Woken = Bare#{ <<"priv-wallet">> => ar_wallet:new(), <<"http-server">> => Ref },
            Proc = dedupe_proc(Opts),
            ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
            Server = start(ProcID, Proc, Woken),
            A = schedule(Server,
                hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 1 }, Opts)),
            {ok, Stored} = dev_scheduler_cache:read(ProcID, slot_of(A), Opts),
            assert_signed_by_scheduler(Stored, Opts),
            % A process that names the node's own key, woken with another.
            NodeAddr = hb_util:human_id(hb_opts:address(Opts)),
            Own = hb_message:commit(#{
                <<"device">> => <<"process@1.0">>, <<"type">> => <<"Process">>,
                <<"scheduler-device">> => <<"scheduler@1.0">>,
                <<"scheduler-location">> => NodeAddr,
                <<"test-random-seed">> => rand:uniform(1 bsl 40) }, Opts),
            OwnID = hb_util:human_id(hb_message:id(Own, all, Opts)),
            B = schedule(start(OwnID, Own, Woken),
                hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 2 }, Opts)),
            {ok, OwnStored} = dev_scheduler_cache:read(OwnID, slot_of(B), Opts),
            ?assert(hb_message:verify(OwnStored, [NodeAddr], Opts)),
            Unheld = dedupe_proc(Opts),
            UnheldID = hb_util:human_id(hb_message:id(Unheld, all, Opts)),
            ?assertThrow(scheduler_holds_no_named_key,
                start(UnheldID, Unheld, Bare#{ <<"priv-wallet">> => ar_wallet:new() })),
            ?assertEqual(not_found, dev_scheduler_cache:latest(UnheldID, Opts))
        after
            persistent_term:erase({hb_http_server, node_msg, Ref})
        end
    end}.

%% @doc A message whose slot the cold tier moved off local disk is still
%% assigned only once: re-posted, it waits (503, retry in a second) while its
%% range's IDs are fetched from the share, then is refused with its first
%% slot; with the share gone and those IDs not in memory it waits (503)
%% instead; a new message is scheduled either way.
reposted_after_cold_prune_test_() ->
    {timeout, 120, fun() ->
        Wallet = hb:wallet(),
        Store = small_store(hb_test_utils:test_store(hb_store_lmdb, <<"dedupe-cold">>)),
        Share = <<(maps:get(<<"name">>, Store))/binary, "-share">>,
        Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store],
                  <<"scheduling-mode">> => local_confirmation,
                  <<"process-compute-on-schedule">> => false,
                  <<"cold-tier">> => #{ <<"path">> => Share, <<"hot-slots">> => 16,
                      <<"hot-slots-floor">> => 16, <<"io-timeout-ms">> => 2000,
                      <<"arweave-gateway">> => false } },
        ok = hb_store:start([Store], #{}, Opts),
        Proc = dedupe_proc(Opts),
        ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
        Server = start(ProcID, Proc, Opts),
        Msg = fun(N) -> hb_message:commit(#{ <<"type">> => <<"Message">>,
            <<"n">> => integer_to_binary(N) }, Opts, <<"ans104@1.0">>) end,
        Msgs = [ Msg(N) || N <- lists:seq(1, 60) ],
        Slots = [ slot_of(schedule(Server, M)) || M <- Msgs ],
        ok = dev_scheduler_cache:flush(Opts),
        ok = hb_store_cold:tick(Opts),
        Old = lists:nth(5, Msgs),
        OldSlot = lists:nth(5, Slots),
        [ID] = ids(Old, Opts),
        % Its row is gone from the local store...
        ?assertMatch({error, _}, hb_store:read([Store], #{ <<"read">> =>
            <<"~scheduler@1.0/message-slots/", ProcID/binary, "/", ID/binary>>,
            <<"exact">> => true }, #{})),
        % ...and it waits while its range's IDs are fetched, then is refused
        % all the same, with its first slot.
        ?assertMatch({error, #{ <<"status">> := 503, <<"retry-after">> := 1 }},
            schedule(Server, Old)),
        ?assertMatch({error, #{ <<"status">> := 409, <<"slot">> := OldSlot }},
            schedule_settled(Server, Old)),
        Fresh = slot_of(schedule(Server, Msg(1000))),
        ?assertEqual(lists:last(Slots) + 1, Fresh),
        % The share gone and the IDs not in memory: the old message waits, a
        % new one is scheduled.
        os:cmd("mv " ++ binary_to_list(Share) ++ " " ++ binary_to_list(Share) ++ ".away"),
        ets:delete_all_objects(hb_store_cold_seen),
        try
            ?assertMatch({error, #{ <<"status">> := 503 }}, schedule_settled(Server, Old)),
            ?assertEqual(Fresh + 1, slot_of(schedule(Server, Msg(1001))))
        after
            os:cmd("mv " ++ binary_to_list(Share) ++ ".away " ++ binary_to_list(Share))
        end,
        ?assertMatch({error, #{ <<"status">> := 409, <<"slot">> := OldSlot }},
            schedule_settled(Server, Old))
    end}.

%% `ok' once `Fun()' is true, checked every 20 ms, `Tries' times at most.
wait_until(_Fun, 0) -> timeout;
wait_until(Fun, Tries) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(20), wait_until(Fun, Tries - 1)
    end.

%% `schedule/2', posted again while the answer is "retry in a second"
%% (history being fetched), for two seconds at most.
schedule_settled(Server, Msg) -> schedule_settled(Server, Msg, 100).
schedule_settled(Server, Msg, Tries) ->
    case schedule(Server, Msg) of
        {error, #{ <<"status">> := 503, <<"retry-after">> := 1 }} when Tries > 1 ->
            timer:sleep(20),
            schedule_settled(Server, Msg, Tries - 1);
        R -> R
    end.

%% @doc The share hung (every call on it stalls, and holds its place among
%% the node's bounded calls, as on a hung NFS mount) under load: eight
%% clients post new messages while old ones, whose slots left local disk,
%% are posted again (a lost-push redelivery) and the shipper runs. Every new
%% message is scheduled, in a round trip no worse than with the share well,
%% every slot taken once and in order; and once the share is back every old
%% message is refused with its first slot and nothing was lost.
share_hung_never_slows_scheduling_test_() ->
    {timeout, 300, fun() ->
        Wallet = hb:wallet(),
        Store = small_store(hb_test_utils:test_store(hb_store_lmdb, <<"cold-hung">>)),
        Share = <<(maps:get(<<"name">>, Store))/binary, "-share">>,
        Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store],
                  <<"scheduling-mode">> => local_confirmation,
                  <<"process-compute-on-schedule">> => false,
                  <<"cold-tier">> => #{ <<"path">> => Share, <<"hot-slots">> => 16,
                      <<"hot-slots-floor">> => 16, <<"io-timeout-ms">> => 2000,
                      <<"range-slots">> => 10, <<"arweave-gateway">> => false } },
        ok = hb_store:start([Store], #{}, Opts),
        Proc = dedupe_proc(Opts),
        ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
        Server = start(ProcID, Proc, Opts),
        Msg = fun(N) -> hb_message:commit(#{ <<"type">> => <<"Message">>,
            <<"n">> => integer_to_binary(N) }, Opts, <<"ans104@1.0">>) end,
        Olds = [ Msg(N) || N <- lists:seq(1, 60) ],
        OldSlots = [ slot_of(schedule(Server, M)) || M <- Olds ],
        ok = dev_scheduler_cache:flush(Opts),
        ok = hb_store_cold:tick(Opts),
        Pruned = lists:sublist(lists:zip(Olds, OldSlots), 40),
        % `Clients' clients, each posting `PerClient' new messages, and an old
        % one again before every fifth. The round trip of each new one, in ms.
        Clients = 8, PerClient = 25,
        Load = fun(Base) ->
            Self = self(),
            [ spawn(fun() ->
                  R = [ begin
                            N = Base + C * 1000 + I,
                            I rem 5 =:= 0 andalso
                                begin
                                    {M, _} = lists:nth(rand:uniform(length(Pruned)), Pruned),
                                    catch schedule(Server, M)
                                end,
                            New = Msg(N),
                            T0 = erlang:monotonic_time(microsecond),
                            Res = (catch schedule(Server, New)),
                            {(erlang:monotonic_time(microsecond) - T0) / 1000,
                             try slot_of(Res) catch _:_ -> {failed, Res} end}
                        end
                      || I <- lists:seq(1, PerClient) ],
                  Self ! {done, R}
              end)
            || C <- lists:seq(1, Clients) ],
            lists:append([ receive {done, R} -> R after 280000 -> error(load_timeout) end
                         || _ <- lists:seq(1, Clients) ])
        end,
        Pct = fun(Rs, P) ->
            Sorted = lists:sort([ Ms || {Ms, _} <- Rs ]),
            lists:nth(max(1, round(P * length(Sorted))), Sorted)
        end,
        Report = fun(Label, Rs) ->
            Failed = [ F || {_, {failed, F}} <- Rs ],
            io:format(user, "~n~s: n=~p p50=~.1fms p95=~.1fms max=~.1fms failed=~p~n",
                [Label, length(Rs), Pct(Rs, 0.5), Pct(Rs, 0.95), Pct(Rs, 1.0), length(Failed)]),
            Failed
        end,
        Well = Load(100000),
        [] = Report("share well", Well),
        % The share hangs; the shipper keeps trying it; the IDs fetched while
        % it was well are forgotten, so every old message needs the share.
        catch ets:delete_all_objects(hb_store_cold_seen),
        hb_file:hang(true),
        Shipper = spawn(fun Loop() -> catch hb_store_cold:tick(Opts), timer:sleep(50), Loop() end),
        Hung =
            try Load(200000)
            after
                exit(Shipper, kill),
                hb_file:hang(false)
            end,
        HungFailed = Report("share hung", Hung),
        ?assertEqual([], HungFailed),
        ?assert(Pct(Hung, 0.95) =< max(2 * Pct(Well, 0.95), Pct(Well, 0.95) + 100)),
        % Every slot taken once and in order: the slots of all messages are
        % exactly the next ones.
        AllSlots = lists:sort(OldSlots ++ [ S || {_, S} <- Well ++ Hung ]),
        ?assertEqual(lists:seq(hd(AllSlots), lists:last(AllSlots)), AllSlots),
        % The share back: nothing lost, every old message refused with its slot.
        % A read that began while it hung times out up to `read-timeout-ms'
        % later and trips the share again; the round after that clears it.
        % The calls abandoned while it hung finish first (as they would once a
        % mount comes back), so none races the round for the same file.
        ok = dev_scheduler_cache:flush(Opts),
        ok = wait_until(fun() -> hb_file:in_flight() =:= 0 end, 200),
        ok = hb_store_cold:tick(Opts),
        timer:sleep(2100),
        ok = hb_store_cold:tick(Opts),
        [ ?assertMatch({error, #{ <<"status">> := 409, <<"slot">> := S }},
              schedule_settled(Server, M))
        || {M, S} <- Pruned ],
        Missing = [ {S, R} || S <- lists:seq(0, lists:last(AllSlots)),
                              R <- [dev_scheduler_cache:read(ProcID, S, Opts)],
                              not is_tuple(R) orelse element(1, R) =/= ok ],
        ?assertEqual([], Missing)
    end}.

%% @doc Posting a signed message again is refused with the slot it already
%% has, also as another encoding of the same signature, and with a second
%% signature added. No slot is taken.
reposted_message_refused_test_() ->
    {timeout, 60, fun() ->
        {Opts, _ProcID, _Proc, Server} = dedupe_setup(<<"dedupe-repost">>),
        Msg = hb_message:commit(
            #{ <<"type">> => <<"Message">>, <<"action">> => <<"Feed">> },
            Opts, <<"ans104@1.0">>),
        [ID] = dev_scheduler_cache:signature_ids(Msg, Opts),
        Slot = slot_of(schedule(Server, Msg)),
        ?assertMatch(
            {error, #{ <<"status">> := 409, <<"slot">> := Slot, <<"message">> := ID }},
            schedule(Server, Msg)),
        % The same signature as an ANS-104 item, serialized and read back.
        TX = ar_bundles:deserialize(ar_bundles:serialize(
            hb_message:convert(Msg, <<"ans104@1.0">>, Opts))),
        FromItem = hb_message:convert(TX, <<"structured@1.0">>, <<"ans104@1.0">>, Opts),
        ?assertEqual([ID], dev_scheduler_cache:signature_ids(FromItem, Opts)),
        ?assertMatch({error, #{ <<"slot">> := Slot }}, schedule(Server, FromItem)),
        % ...and through HTTP signature form.
        ViaHTTPSig = hb_message:convert(
            hb_message:convert(Msg, <<"httpsig@1.0">>, Opts),
            <<"structured@1.0">>, <<"httpsig@1.0">>, Opts),
        ?assertMatch({error, #{ <<"slot">> := Slot }}, schedule(Server, ViaHTTPSig)),
        % A second signature does not make it a new message.
        Twice = hb_message:commit(Msg, Opts#{ <<"priv-wallet">> => ar_wallet:new() }),
        ?assertMatch({error, #{ <<"slot">> := Slot, <<"message">> := ID }},
            schedule(Server, Twice)),
        ?assertMatch(#{ current := Slot }, info(Server))
    end}.

%% @doc The same content signed twice is two messages: both are assigned.
same_content_new_signature_assigned_test_() ->
    {timeout, 60, fun() ->
        {Opts, _ProcID, _Proc, Server} = dedupe_setup(<<"dedupe-resign">>),
        Content = #{ <<"type">> => <<"Message">>, <<"action">> => <<"Feed">> },
        A = hb_message:commit(Content, Opts),
        B = hb_message:commit(Content, Opts),
        ?assertNotEqual(dev_scheduler_cache:signature_ids(A, Opts),
            dev_scheduler_cache:signature_ids(B, Opts)),
        S1 = slot_of(schedule(Server, A)),
        S2 = slot_of(schedule(Server, B)),
        ?assertEqual(S1 + 1, S2)
    end}.

%% @doc An admitted outbox entry is assigned once however often it is signed
%% again, and its assignment carries the admission (`dev_scheduler_admission'),
%% read back the same from the store.
admitted_entry_assigned_once_test_() ->
    {timeout, 60, fun() ->
        {Opts, ProcID, _Proc, Server} = dedupe_setup(<<"dedupe-admitted">>),
        Push =
            fun() ->
                Msg = hb_message:commit(#{
                    <<"type">> => <<"Message">>, <<"target">> => ProcID,
                    <<"from-process">> => ProcID, <<"from-slot">> => 4,
                    <<"from-outbox-key">> => <<"1">>, <<"from-entry">> => ProcID,
                    <<"from-scheduler">> =>
                        hb_util:human_id(ar_wallet:to_address(hb:wallet())) },
                    Opts, <<"httpsig@1.0">>),
                {ok, Admitted} = dev_scheduler_admission:admit(ProcID, Msg, Opts),
                Admitted
            end,
        A = schedule(Server, Push()),
        Slot = slot_of(A),
        ?assertEqual(<<"local">>, hb_ao:get(<<"admit-policy">>, A, #{})),
        ?assertEqual(4, hb_util:int(hb_ao:get(<<"admit-slot">>, A, #{}))),
        ?assertMatch({error, #{ <<"status">> := 409, <<"slot">> := Slot }},
            schedule(Server, Push())),
        {ok, Stored} = dev_scheduler_cache:read(ProcID, Slot, Opts),
        ?assertMatch([_], dev_scheduler_admission:ids(Stored, Opts)),
        ?assertEqual(dev_scheduler_admission:ids(A, Opts),
            dev_scheduler_admission:ids(Stored, Opts))
    end}.

%% @doc Concurrent posts of one message take exactly one slot.
concurrent_identical_posts_one_slot_test_() ->
    {timeout, 60, fun() ->
        {Opts, ProcID, _Proc, Server} = dedupe_setup(<<"dedupe-concurrent">>),
        Msg = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 1 }, Opts),
        Before = length(dev_scheduler_cache:list(ProcID, Opts)),
        Parent = self(),
        N = 20,
        [ spawn(fun() -> Parent ! {res, schedule(Server, Msg)} end) || _ <- lists:seq(1, N) ],
        Res = [ receive {res, R} -> R after 30000 -> timeout end || _ <- lists:seq(1, N) ],
        {Refused, Assigned} = lists:partition(fun(R) -> element(1, R) == error end,
            [ case R of {error, _} -> R; _ -> {ok, R} end || R <- Res ]),
        ?assertEqual(1, length(Assigned)),
        [{ok, A}] = Assigned,
        Slot = slot_of(A),
        ?assert(lists:all(fun({error, #{ <<"slot">> := S }}) -> S == Slot end, Refused)),
        ?assertEqual(Before + 1, length(dev_scheduler_cache:list(ProcID, Opts)))
    end}.

%% @doc An index row whose assignment was never committed does not refuse the
%% message; an assignment committed without its index row (a crash between
%% the two) gets one when the server starts again.
torn_index_test_() ->
    {timeout, 60, fun() ->
        {Opts, ProcID, Proc, Server} = dedupe_setup(<<"dedupe-torn">>),
        #{ current := Current } = info(Server),
        % A row past the latest slot (its assignment never committed).
        Stale = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 1 }, Opts),
        ok = dev_scheduler_cache:write_message_slot(ProcID, ids(Stale, Opts), Current + 1, Opts),
        ?assertEqual(Current + 1, slot_of(schedule(Server, Stale))),
        % A row naming a slot that carries another message (the slot reused).
        Other = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 2 }, Opts),
        ok = dev_scheduler_cache:write_message_slot(ProcID, ids(Other, Opts), Current + 1, Opts),
        ?assertEqual(Current + 2, slot_of(schedule(Server, Other))),
        % An assignment written as a crash would leave it: no index row.
        Unindexed = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 3 }, Opts),
        #{ base_state_hashpath := Base } = info(Server),
        ok = dev_scheduler_cache:write(ProcID, #{
            <<"variant">> => <<"ao.N.1">>, <<"type">> => <<"Assignment">>,
            <<"process">> => ProcID, <<"slot">> => Current + 3,
            <<"base-hashpath">> => Base, <<"body">> => Unindexed }, Opts),
        ok = dev_scheduler_cache:flush(Opts),
        ?assertEqual(not_found,
            dev_scheduler_cache:find_assigned(ProcID, ids(Unindexed, Opts), Current + 3, Opts)),
        exit(Server, kill),
        timer:sleep(100),
        Server2 = start(ProcID, Proc, Opts),
        ?assertMatch({error, #{ <<"slot">> := S }} when S == Current + 3,
            schedule(Server2, Unindexed)),
        ?assertMatch({error, #{ <<"slot">> := S }} when S == Current + 1,
            schedule(Server2, Stale))
    end}.

%% @doc After the server is killed and the store closed and opened again, a
%% message that is not the latest slot is still refused, from its index row
%% on disk. (A real `kill -9' of the VM loses only what is not flushed, and
%% a slot is flushed before it is confirmed; that case is run outside eunit.)
refused_after_restart_test_() ->
    {timeout, 60, fun() ->
        {Opts, ProcID, Proc, Server} = dedupe_setup(<<"dedupe-restart">>),
        [Store] = hb_opts:get(store, [], Opts),
        Msg = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 1 }, Opts),
        Later = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 2 }, Opts),
        Slot = slot_of(schedule(Server, Msg)),
        _ = schedule(Server, Later),
        exit(Server, kill),
        timer:sleep(100),
        hb_store:stop(Store),
        ok = hb_store:start([Store], #{}, Opts),
        Server2 = start(ProcID, Proc, Opts),
        ?assertMatch({error, #{ <<"status">> := 409, <<"slot">> := Slot }},
            schedule(Server2, Msg)),
        ?assertMatch(#{ current := S } when S == Slot + 1, info(Server2))
    end}.

%% @doc A fresh process with its own LMDB store and a started scheduler.
batch_test_server(Name) ->
    Wallet = hb:wallet(),
    Store = small_store(hb_test_utils:test_store(hb_store_lmdb, Name)),
    Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store],
              <<"scheduling-mode">> => local_confirmation },
    ok = hb_store:start([Store], #{}, Opts),
    Address = hb_util:human_id(ar_wallet:to_address(Wallet)),
    Proc = hb_message:commit(#{
        <<"device">> => <<"process@1.0">>, <<"type">> => <<"Process">>,
        <<"scheduler-device">> => <<"scheduler@1.0">>,
        <<"scheduler-location">> => Address,
        <<"test-random-seed">> => rand:uniform(1 bsl 40) }, Opts),
    ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
    {start(ProcID, Proc, Opts), Opts}.

%% @doc Send `N' schedule requests while the server is suspended, so that all
%% of them are queued when it next runs. Returns the messages in send order.
queue_requests(Server, N, Opts) ->
    Msgs = [ hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts)
           || I <- lists:seq(1, N) ],
    erlang:suspend_process(Server),
    Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
    [ Server ! {schedule, M, self(), Abort} || M <- Msgs ],
    Msgs.

%% @doc Every confirmation in arrival order, as `{Message, Slot}'.
confirmations(Msgs, Opts) ->
    [ receive
          {scheduled, M, A} -> {M, hb_util:int(hb_ao:get(<<"slot">>, A, Opts))}
      after 30000 -> timeout
      end
    || M <- Msgs ].

%% @doc Queued requests share one flush, and are confirmed in slot order,
%% which is the order they arrived in.
queued_requests_share_one_flush_test_() ->
    {timeout, 90, fun() ->
        {Server, Opts} = batch_test_server(<<"sched-batch">>),
        {module, CacheMod} = erlang:fun_info(fun dev_scheduler_cache:flush/1, module),
        N = 10,
        Msgs = queue_requests(Server, N, Opts),
        % The server's appender starts each flush (`appender/2').
        erlang:trace_pattern({CacheMod, flush_async, 3}, true, [local, call_count]),
        erlang:trace(Server, true, [call, set_on_spawn]),
        erlang:resume_process(Server),
        Confirmed = confirmations(Msgs, Opts),
        erlang:trace(Server, false, [call, set_on_spawn]),
        {call_count, Flushes} = erlang:trace_info({CacheMod, flush_async, 3}, call_count),
        erlang:trace_pattern({CacheMod, flush_async, 3}, false, [local, call_count]),
        ?assertEqual(lists:zip(Msgs, lists:seq(0, N - 1)), Confirmed),
        ?assertEqual(1, Flushes)
    end}.

%% @doc No client hears of its slot before the flush that follows the write of
%% its assignment has returned: the server's own calls and sends, in order.
no_confirmation_before_its_flush_test_() ->
    {timeout, 90, fun() ->
        {Server, Opts} = batch_test_server(<<"sched-batch-order">>),
        {module, CacheMod} = erlang:fun_info(fun dev_scheduler_cache:flush/1, module),
        Parent = self(),
        Tracer = spawn(fun() -> collect_trace([], Parent) end),
        Msgs = queue_requests(Server, 6, Opts),
        erlang:trace_pattern({CacheMod, write, 3}, true, [global]),
        % The server's appender writes (`commit/3'): every process's calls,
        % the server's messages, in time order.
        Flags = [{tracer, Tracer}, monotonic_timestamp],
        erlang:trace(all, true, [call | Flags]),
        erlang:trace(Server, true, [send, 'receive' | Flags]),
        erlang:resume_process(Server),
        Confirmed = confirmations(Msgs, Opts),
        erlang:trace(all, false, [call]),
        erlang:trace(Server, false, [send, 'receive']),
        erlang:trace_pattern({CacheMod, '_', '_'}, false, [global]),
        Tracer ! {done, self()},
        Events =
            [ erlang:delete_element(tuple_size(Ev), setelement(1, Ev, trace))
            || {_, Ev} <- lists:keysort(1,
                   [ {element(tuple_size(Ev), Ev), Ev}
                   || Ev <- receive {events, E} -> E after 5000 -> [] end,
                      element(1, Ev) == trace_ts ]) ],
        % Walk the server's events: a write makes its slot pending, a flush
        % that returns makes every pending slot durable, and a confirmation
        % is only allowed for a durable slot.
        Check =
            fun Walk([], _Pending, _Durable) -> ok;
                Walk([{write, Slot} | Rest], Pending, Durable) ->
                    Walk(Rest, [Slot | Pending], Durable);
                Walk([flushed | Rest], Pending, Durable) ->
                    Walk(Rest, [], Pending ++ Durable);
                Walk([{confirmed, Slot} | Rest], Pending, Durable) ->
                    ?assert(lists:member(Slot, Durable)),
                    Walk(Rest, Pending, Durable)
            end,
        Classified =
            [ Ev || Raw <- Events, Ev <- [classify(Raw, CacheMod, Opts)], Ev =/= skip ],
        ?assertEqual(6, length([ x || {confirmed, _} <- Classified ])),
        ?assertEqual(ok, Check(Classified, [], [])),
        ?assertEqual(lists:seq(0, 5), [ S || {_, S} <- Confirmed ])
    end}.

classify({trace, _, call, {Mod, write, [_, Assignment, _]}}, Mod, Opts) ->
    {write, hb_util:int(hb_ao:get(<<"slot">>, Assignment, Opts))};
classify({trace, _, 'receive', {flushed, _, ok}}, _Mod, _Opts) ->
    flushed;
classify({trace, _, send, {scheduled, _, Assignment}, _}, _Mod, Opts) ->
    {confirmed, hb_util:int(hb_ao:get(<<"slot">>, Assignment, Opts))};
classify(_, _, _) -> skip.

collect_trace(Acc, Parent) ->
    receive
        {done, From} -> From ! {events, lists:reverse(Acc)};
        Ev -> collect_trace([Ev | Acc], Parent)
    end.

%% @doc A request to an idle server is flushed and confirmed at once: it does
%% not wait for others to share its flush.
idle_request_confirmed_alone_test_() ->
    {timeout, 60, fun() ->
        {Server, Opts} = batch_test_server(<<"sched-batch-idle">>),
        {module, CacheMod} = erlang:fun_info(fun dev_scheduler_cache:flush/1, module),
        erlang:trace_pattern({CacheMod, flush_async, 3}, true, [local, call_count]),
        erlang:trace(Server, true, [call, set_on_spawn]),
        Times =
            [ begin
                  Msg = hb_message:commit(
                      #{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts),
                  {T, _} = timer:tc(fun() -> schedule(Server, Msg) end),
                  T div 1000
              end
            || I <- lists:seq(1, 3) ],
        erlang:trace(Server, false, [call, set_on_spawn]),
        {call_count, Flushes} = erlang:trace_info({CacheMod, flush_async, 3}, call_count),
        erlang:trace_pattern({CacheMod, flush_async, 3}, false, [local, call_count]),
        ?assertEqual(3, Flushes),
        ?assert(lists:max(Times) < 2000)
    end}.

%% @doc A lookup that misses reads its row by exact key: no prefix scan, which
%% would commit the batch's pending writes before reading.
index_miss_reads_no_prefix_test_() ->
    {timeout, 60, fun() ->
        {Opts, ProcID, _Proc, Server} = dedupe_setup(<<"dedupe-exact">>),
        _ = schedule(Server, hb_message:commit(#{ <<"type">> => <<"Message">> }, Opts)),
        % A pending write, as in the middle of a batch.
        ok = dev_scheduler_cache:write_message_slot(
            ProcID, [hb_util:human_id(crypto:strong_rand_bytes(32))], 0, Opts),
        New = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 2 }, Opts),
        erlang:trace_pattern({hb_store_lmdb, read_prefix_rows, 2}, true, [local, call_count]),
        erlang:trace(self(), true, [call]),
        ?assertEqual(not_found,
            dev_scheduler_cache:find_assigned(ProcID, ids(New, Opts), 0, Opts)),
        erlang:trace(self(), false, [call]),
        {call_count, Prefix} =
            erlang:trace_info({hb_store_lmdb, read_prefix_rows, 2}, call_count),
        erlang:trace_pattern({hb_store_lmdb, read_prefix_rows, 2}, false, [local, call_count]),
        ?assertEqual(0, Prefix)
    end}.

%% @doc A message posted twice inside one batch takes one slot; the second post
%% is refused, naming it, and only after the flush that made it durable.
duplicate_in_batch_refused_after_flush_test_() ->
    {timeout, 90, fun() ->
        {Opts, _ProcID, _Proc, Server} = dedupe_setup(<<"dedupe-batch">>),
        M = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 1 }, Opts),
        M2 = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 2 }, Opts),
        Parent = self(),
        Tracer = spawn(fun() -> collect_trace([], Parent) end),
        erlang:suspend_process(Server),
        Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
        [ Server ! {schedule, X, self(), Abort} || X <- [M, M, M2] ],
        erlang:trace(Server, true, ['receive', send, {tracer, Tracer}]),
        erlang:resume_process(Server),
        Replies = [ receive {R, _, V} when R == scheduled; R == refused -> {R, V}
                    after 30000 -> timeout end || _ <- lists:seq(1, 3) ],
        erlang:trace(Server, false, ['receive', send]),
        Tracer ! {done, self()},
        Events = receive {events, E} -> E after 5000 -> [] end,
        [{scheduled, A1}, {refused, #{ <<"status">> := 409, <<"slot">> := S1 }},
            {scheduled, A2}] = Replies,
        ?assertEqual(S1, slot_of(A1)),
        ?assertEqual(S1 + 1, slot_of(A2)),
        Order =
            [ case Ev of
                  {trace, _, 'receive', {flushed, _, ok}} -> flushed;
                  {trace, _, send, {refused, _, _}, _} -> refused;
                  _ -> skip
              end || Ev <- Events ],
        ?assertEqual([flushed, refused], [ X || X <- Order, X =/= skip ])
    end}.

%% @doc If a batch's flush fails, nobody is answered, not even a refusal, and
%% the server stops: a new one resumes from what the store holds.
failed_flush_answers_nobody_and_stops_test_() ->
    {timeout, 90, fun() ->
        Wallet = hb:wallet(),
        Inner = small_store(hb_test_utils:test_store(hb_store_lmdb, <<"dedupe-flushfail">>)),
        Store = hb_store_offsite_journal:wrap(Inner,
            #{ <<"path">> => <<(maps:get(<<"name">>, Inner))/binary, "-export">> }),
        Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store],
                  <<"scheduling-mode">> => local_confirmation },
        ok = hb_store:start([Store], #{}, Opts),
        Proc = dedupe_proc(Opts),
        ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
        Server = start(ProcID, Proc, Opts),
        M = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 1 }, Opts),
        Ref = monitor(process, Server),
        erlang:suspend_process(Server),
        Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
        [ Server ! {schedule, M, self(), Abort} || _ <- [1, 2] ],
        persistent_term:put({hb_store_offsite_journal, fail_sync}, true),
        try
            erlang:resume_process(Server),
            ?assertMatch({'DOWN', Ref, process, Server, {scheduler_flush_failed, _}},
                receive {'DOWN', Ref, _, _, _} = D -> D after 10000 -> timeout end),
            ?assertEqual(none,
                receive {R, M, _} when R == scheduled; R == refused -> R after 500 -> none end)
        after
            persistent_term:erase({hb_store_offsite_journal, fail_sync})
        end
    end}.

%% @doc A process whose scheduler store is journaled, as the irreplaceable
%% store is on a node that exports it.
journal_server(Tag) ->
    Wallet = hb:wallet(),
    Inner = small_store(hb_test_utils:test_store(hb_store_lmdb, Tag)),
    Store = hb_store_offsite_journal:wrap(Inner,
        #{ <<"path">> => <<(maps:get(<<"name">>, Inner))/binary, "-export">>,
           <<"fsync-ms">> => 600000 }),
    Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store],
              <<"scheduling-mode">> => local_confirmation,
              <<"process-compute-on-schedule">> => false },
    ok = hb_store:start([Store], #{}, Opts),
    Proc = dedupe_proc(Opts),
    ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
    {Opts, ProcID, Proc, start(ProcID, Proc, Opts)}.

with_sync_delay(Ms, Fun) ->
    persistent_term:put({hb_store_offsite_journal, sync_delay_ms}, Ms),
    try Fun()
    after persistent_term:erase({hb_store_offsite_journal, sync_delay_ms})
    end.

%% @doc The server does not wait for a batch's flush: with every sync taking
%% half a second, a second request is assigned while the first one's flush is
%% still running. Nobody is told before their flush, and both are confirmed,
%% in slot order.
assigns_while_a_flush_is_in_flight_test_() ->
    {timeout, 60, fun() ->
        {Opts, _ProcID, _Proc, Server} = journal_server(<<"sched-pipeline">>),
        #{ current := C } = info(Server),
        [M1, M2] = [ hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts)
                   || I <- [1, 2] ],
        with_sync_delay(500, fun() ->
            Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
            Server ! {schedule, M1, self(), Abort},
            timer:sleep(100),
            Server ! {schedule, M2, self(), Abort},
            timer:sleep(100),
            ?assertMatch(#{ current := N } when N == C + 2, info(Server)),
            ?assertEqual(none, receive {scheduled, _, _} -> early after 0 -> none end),
            ?assertEqual([{M1, C + 1}, {M2, C + 2}], confirmations([M1, M2], Opts))
        end)
    end}.

%% @doc A slot is acknowledged only once it is durable, and its stamp holds
%% back a reader of the process (`lib_process_asof') until exactly then: no
%% sender is ever told a slot a reader may not see. While the flush is
%% delayed the stamps are held; each confirmation finds its own gone.
stamp_is_held_until_the_slot_is_confirmed_test_() ->
    {timeout, 60, fun() ->
        {Opts, ProcID, _Proc, Server} = journal_server(<<"sched-asof-held">>),
        Held = fun() -> length(ets:match_object(?UNSETTLED, {'_', ProcID, '_'})) end,
        [M1, M2] = [ hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts)
                   || I <- [1, 2] ],
        with_sync_delay(500, fun() ->
            Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
            Server ! {schedule, M1, self(), Abort},
            Server ! {schedule, M2, self(), Abort},
            timer:sleep(150),
            ?assertEqual(none, receive {scheduled, _, _} -> early after 0 -> none end),
            ?assertEqual(2, Held()),
            lists:foreach(
                fun(M) ->
                    receive {scheduled, M, A} ->
                        Stamp = hb_util:int(hb_ao:get(<<"timestamp">>, A, Opts)),
                        ?assertEqual([], ets:lookup(?UNSETTLED, Stamp))
                    after 10000 -> error(not_confirmed)
                    end
                end,
                [M1, M2]),
            ?assertEqual(0, Held())
        end)
    end}.

%% @doc A batch whose flush fails is confirmed to nobody, and its stamps
%% stay: a reader waits rather than read past slots that may be on disk. The
%% process's next server, starting from what is on disk, forgets them, and
%% only that server: the node and every other process's server go on.
failed_flush_holds_its_stamps_until_restart_test_() ->
    {timeout, 90, fun() ->
        Wallet = hb:wallet(),
        Inner = small_store(hb_test_utils:test_store(hb_store_lmdb, <<"asof-flushfail">>)),
        Store = hb_store_offsite_journal:wrap(Inner,
            #{ <<"path">> => <<(maps:get(<<"name">>, Inner))/binary, "-export">> }),
        Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store],
                  <<"scheduling-mode">> => local_confirmation },
        ok = hb_store:start([Store], #{}, Opts),
        Proc = dedupe_proc(Opts),
        ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
        Server = start(ProcID, Proc, Opts),
        M = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 1 }, Opts),
        Ref = monitor(process, Server),
        erlang:suspend_process(Server),
        Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
        Server ! {schedule, M, self(), Abort},
        persistent_term:put({hb_store_offsite_journal, fail_sync}, true),
        try
            erlang:resume_process(Server),
            ?assertMatch({'DOWN', Ref, process, Server, {scheduler_flush_failed, _}},
                receive {'DOWN', Ref, _, _, _} = D -> D after 10000 -> timeout end)
        after
            persistent_term:erase({hb_store_offsite_journal, fail_sync})
        end,
        ?assertMatch([_ | _], ets:match_object(?UNSETTLED, {'_', ProcID, '_'})),
        % The journal is poisoned for good; the next server reads a store
        % that works.
        Fresh = hb_test_utils:test_store(hb_store_lmdb, <<"asof-flushfail-next">>),
        ok = hb_store:start([Fresh], #{}, Opts),
        Next = start(ProcID, Proc, Opts#{ <<"store">> => [Fresh] }),
        ?assert(is_process_alive(Next)),
        ?assertEqual([], ets:match_object(?UNSETTLED, {'_', ProcID, '_'}))
    end}.

%% @doc The server does not wait for the journal writer either: with the
%% writer suspended, two batches are assigned, one after the other, and a
%% third request is answered (`info'); nobody is told a slot until the writer
%% runs again, then all are, in slot order. A message posted again while its
%% first post is in flight, unwritten, is refused with that slot.
assigns_while_the_writer_waits_test_() ->
    {timeout, 60, fun() ->
        {Opts, _ProcID, _Proc, Server} = journal_server(<<"sched-writer-wait">>),
        #{ current := C } = info(Server),
        [Store] = hb_opts:get(store, no_viable_store, Opts),
        Writer = hb_name:lookup({hb_store_offsite_journal, writer, maps:get(<<"name">>, Store)}),
        true = is_pid(Writer),
        [M1, M2] = [ hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts)
                   || I <- [1, 2] ],
        erlang:suspend_process(Writer),
        Info =
            try
                Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
                Server ! {schedule, M1, self(), Abort},
                timer:sleep(100),
                Server ! {schedule, M2, self(), Abort},
                timer:sleep(100),
                Server ! {schedule, M1, self(), Abort},
                timer:sleep(100),
                Server ! {info, self()},
                I0 = receive {info, I} -> I after 2000 -> blocked end,
                ?assertEqual(none,
                    receive {R, _, _} when R == scheduled; R == refused -> early
                    after 0 -> none end),
                I0
            after
                erlang:resume_process(Writer)
            end,
        ?assertMatch(#{ current := N } when N == C + 2, Info),
        Replies = [ receive {R, _, V} when R == scheduled; R == refused -> {R, V}
                    after 30000 -> timeout end || _ <- lists:seq(1, 3) ],
        ?assertMatch([{scheduled, _}, {scheduled, _},
                      {refused, #{ <<"status">> := 409, <<"slot">> := S }}] when S == C + 1,
            Replies),
        ?assertEqual([C + 1, C + 2], [ slot_of(A) || {scheduled, A} <- Replies ])
    end}.

%% @doc A flush that fails confirms nothing that is in flight, from any batch,
%% and stops the server.
failed_flush_confirms_nothing_in_flight_test_() ->
    {timeout, 60, fun() ->
        {Opts, _ProcID, _Proc, Server} = journal_server(<<"sched-pipeline-fail">>),
        #{ current := C } = info(Server),
        Ref = monitor(process, Server),
        [M1, M2] = [ hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts)
                   || I <- [1, 2] ],
        try
            with_sync_delay(500, fun() ->
                Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
                Server ! {schedule, M1, self(), Abort},
                timer:sleep(100),
                Server ! {schedule, M2, self(), Abort},
                timer:sleep(100),
                ?assertMatch(#{ current := N } when N == C + 2, info(Server)),
                persistent_term:put({hb_store_offsite_journal, fail_sync}, true),
                ?assertMatch({'DOWN', Ref, process, Server, {scheduler_flush_failed, _}},
                    receive {'DOWN', Ref, _, _, _} = D -> D after 10000 -> timeout end),
                ?assertEqual(none,
                    receive {R, _, _} when R == scheduled; R == refused -> R
                    after 500 -> none
                    end)
            end)
        after
            persistent_term:erase({hb_store_offsite_journal, fail_sync})
        end
    end}.

%% @doc Many clients scheduling into one process at once, each message posted
%% twice, through a journaled store whose every sync is slow: each message
%% takes exactly one slot, the slots are consecutive, the second post is
%% refused naming the first's slot, and no confirmation or refusal is sent
%% before a sync of the journal that began after its batch was written has
%% returned. After the server is killed, a new one refuses every message again.
concurrent_schedules_once_and_durable_test_() ->
    {timeout, 120, fun() ->
        {Opts, ProcID, Proc, Server} = journal_server(<<"sched-concurrent">>),
        #{ current := C } = info(Server),
        M = 40,
        Msgs = [ hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts)
               || I <- lists:seq(1, M) ],
        Parent = self(),
        Tracer = spawn(fun() -> collect_trace([], Parent) end),
        {module, CacheMod} = erlang:fun_info(fun dev_scheduler_cache:flush/1, module),
        Flags = [call, {tracer, Tracer}, monotonic_timestamp],
        erlang:trace_pattern({hb_store_offsite_journal, datasync, 2},
            [{'_', [], [{return_trace}]}], [local]),
        erlang:trace_pattern({CacheMod, write, 3}, true, [global]),
        erlang:trace_pattern({CacheMod, flush_async, 3}, true, [global]),
        erlang:trace_pattern({hb_store_offsite_journal, write_groups, 2}, true, [local]),
        erlang:trace(all, true, Flags),
        erlang:trace(Server, true, [send | Flags]),
        Results =
            with_sync_delay(30, fun() ->
                [ spawn(fun() -> Parent ! {res, X, schedule(Server, X)} end)
                || X <- Msgs ++ lists:reverse(Msgs) ],
                [ receive {res, X, R} -> {X, R} after 60000 -> timeout end
                || _ <- lists:seq(1, 2 * M) ]
            end),
        erlang:trace(all, false, [call]),
        erlang:trace(Server, false, [send, call]),
        erlang:trace_pattern({'_', '_', '_'}, false, [local]),
        erlang:trace_pattern({'_', '_', '_'}, false, [global]),
        Tracer ! {done, self()},
        Events = receive {events, E} -> E after 5000 -> [] end,
        % Exactly once: one slot per message, consecutive, the other post
        % refused with that slot.
        PerMsg =
            [ lists:sort([ case R of
                               {error, #{ <<"status">> := 409, <<"slot">> := S }} -> {refused, S};
                               A -> {assigned, slot_of(A)}
                           end || {Y, R} <- Results, Y == X ])
            || X <- Msgs ],
        ?assert(lists:all(fun([{assigned, S}, {refused, S}]) -> true; (_) -> false end, PerMsg)),
        ?assertEqual(lists:seq(C + 1, C + M), lists:sort([ S || [{assigned, S}, _] <- PerMsg ])),
        % Durable before told: walk the events in time order. A batch's slots
        % are held when the appender writes them, journaled when it commits
        % them, and count as written when it then starts the flush; a sync
        % that starts after that covers them once it returns.
        Sorted = lists:keysort(1, [ {element(tuple_size(Ev), Ev), Ev} || Ev <- Events ]),
        Walk =
            fun W([], _Written, _Syncing, _Durable) -> ok;
                W([{_, Ev} | Rest], Written, Syncing, Durable) ->
                    case Ev of
                        {trace_ts, _, call, {CacheMod, write, [_, A, _]}, _} ->
                            W(Rest, [{pending, slot_of(A)} | Written], Syncing, Durable);
                        {trace_ts, _, call, {hb_store_offsite_journal, write_groups, [_, Groups]}, _} ->
                            Slots = [ S || {<<"~scheduler@1.0/assignments/", K/binary>>, _}
                                               <- lists:append(Groups),
                                           [_, N] <- [binary:split(K, <<"/">>, [global])],
                                           S <- [catch binary_to_integer(N)], is_integer(S) ],
                            W(Rest, [ case lists:member(S, Slots) of
                                          true -> {committed, S};
                                          false -> X
                                      end || X = {_, S} <- Written ], Syncing, Durable);
                        {trace_ts, _, call, {CacheMod, flush_async, _}, _} ->
                            W(Rest, [ case X of
                                          {committed, S} -> {written, S};
                                          _ -> X
                                      end || X <- Written ], Syncing, Durable);
                        {trace_ts, P, call, {hb_store_offsite_journal, datasync, _}, _} ->
                            Covered = [ S || {written, S} <- Written ],
                            W(Rest, Written, Syncing#{ P => Covered }, Durable);
                        {trace_ts, P, return_from, {hb_store_offsite_journal, datasync, 2}, ok, _} ->
                            W(Rest, Written, maps:remove(P, Syncing),
                                maps:get(P, Syncing, []) ++ Durable);
                        {trace_ts, Server, send, {scheduled, _, A}, _, _} ->
                            ?assert(lists:member(slot_of(A), Durable)),
                            W(Rest, Written, Syncing, Durable);
                        {trace_ts, Server, send, {refused, _, #{ <<"slot">> := S }}, _, _} ->
                            ?assert(lists:member(S, Durable)),
                            W(Rest, Written, Syncing, Durable);
                        _ -> W(Rest, Written, Syncing, Durable)
                    end
            end,
        ?assertEqual(ok, Walk(Sorted, [], #{}, [])),
        ?assertEqual(M, length([ x || {_, {trace_ts, _, send, {scheduled, _, _}, _, _}} <- Sorted ])),
        % ...and what was confirmed survives the server.
        exit(Server, kill),
        timer:sleep(100),
        Server2 = start(ProcID, Proc, Opts),
        ?assertEqual(
            [ S || [{assigned, S}, _] <- PerMsg ],
            [ case schedule(Server2, X) of
                  {error, #{ <<"slot">> := S }} -> S;
                  Other -> Other
              end || X <- Msgs ])
    end}.

%% @doc Assignments written without their index rows, as many as one batch,
%% get them when the server starts again.
start_repairs_last_batch_test_() ->
    {timeout, 90, fun() ->
        {Opts, ProcID, Proc, Server} = dedupe_setup(<<"dedupe-repair">>),
        Msgs = [ hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts)
               || I <- lists:seq(1, 5) ],
        Slots = [ slot_of(schedule(Server, X)) || X <- Msgs ],
        exit(Server, kill),
        timer:sleep(100),
        [Store] = hb_opts:get(store, [], Opts),
        #{ <<"db">> := DB } = hb_store:find(Store),
        {ok, _} = elmdb:delete_batch(DB,
            [ <<"~scheduler@1.0/message-slots/", ProcID/binary, "/", ID/binary>>
            || X <- Msgs, ID <- ids(X, Opts) ]),
        ok = hb_store:flush(Store, #{}),
        Server2 = start(ProcID, Proc, Opts),
        ?assertEqual(
            [ {error, S} || S <- Slots ],
            [ case schedule(Server2, X) of
                  {error, #{ <<"slot">> := S }} -> {error, S};
                  Other -> Other
              end || X <- Msgs ])
    end}.

%% @doc A batch is one call to the journal's writer, however many requests it
%% holds and however many store writes each assignment makes (each used to be
%% a round trip of its own, ~9+ per assignment, serialised node-wide).
journal_batch_is_one_writer_call_test_() ->
    {timeout, 90, fun() ->
        {Opts, _ProcID, _Proc, Server} = journal_server(<<"sched-onecall">>),
        [Store] = maps:get(<<"store">>, Opts),
        #{ appended := A0 } = hb_store_offsite_journal:status(Store),
        N = 5,
        Msgs = queue_requests(Server, N, Opts),
        erlang:resume_process(Server),
        Confirmed = confirmations(Msgs, Opts),
        #{ current := C } = info(Server),
        ?assertEqual(lists:zip(Msgs, lists:seq(C - N + 1, C)), Confirmed),
        ?assertMatch(#{ appended := A } when A == A0 + 1,
            hb_store_offsite_journal:status(Store))
    end}.

%% @doc With the batch's writes held until it ends, a message posted twice in
%% one batch is still assigned once (the batch's own slots), and posted again
%% in a later batch it is refused from the store.
journal_duplicate_in_batch_refused_test_() ->
    {timeout, 90, fun() ->
        {Opts, _ProcID, _Proc, Server} = journal_server(<<"sched-dupe-held">>),
        M = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 1 }, Opts),
        M2 = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 2 }, Opts),
        erlang:suspend_process(Server),
        Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
        [ Server ! {schedule, X, self(), Abort} || X <- [M, M, M2] ],
        erlang:resume_process(Server),
        Replies = [ receive {R, _, V} when R == scheduled; R == refused -> {R, V}
                    after 30000 -> timeout end || _ <- lists:seq(1, 3) ],
        [{scheduled, A1}, {refused, #{ <<"status">> := 409, <<"slot">> := S1 }},
            {scheduled, A2}] = Replies,
        ?assertEqual(S1, slot_of(A1)),
        ?assertEqual(S1 + 1, slot_of(A2)),
        ?assertMatch({error, #{ <<"status">> := 409, <<"slot">> := S1 }},
            schedule(Server, M))
    end}.

%% @doc A flush failure reported for a batch that a later flush already
%% confirmed changes nothing; one for a batch still in flight stops the
%% server, as before.
flush_error_after_confirmed_ignored_test() ->
    State = #{ inflight => queue:new(), flushing => #{} },
    ?assertEqual(State, flushed(State, make_ref(), {error, late_timeout})),
    Ref = make_ref(),
    ?assertExit({scheduler_flush_failed, eio},
        flushed(State#{ flushing := #{ Ref => 1 } }, Ref, {error, eio})).

%%% Crash recovery of a journaled scheduler store, the journal being the
%%% inner store's write-ahead log: a round confirms on the journal alone and
%%% the inner store is made durable by checkpoints. Each test confirms slots,
%%% crashes, and starts a new store and server on the disk the crash left
%%% (`wal_crash_image/4'). The inner store is the worst a crash may leave
%%% it: as of its last checkpoint (its data file copied then), with nothing
%%% committed since. Every test fails if the start does not replay the
%%% journal (`skip_replay').

-define(OJ, hb_store_offsite_journal).

%% A journaled scheduler whose inner store commits only when told to (no
%% flusher, no size trigger) and is checkpointed only by the test.
wal_server(Tag) -> wal_server(Tag, rsa).
wal_server(Tag, KeyType) ->
    case ets:whereis(hb_store_offsite_journal_synced) of
        undefined ->
            ets:new(hb_store_offsite_journal_synced, [named_table, public, set,
                                                      {heir, whereis(init), none}]);
        _ -> ok
    end,
    Inner = wal_inner(hb_test_utils:test_store(hb_store_lmdb, Tag)),
    Store = wal_wrap(Inner),
    Opts = with_scheduler_key(KeyType,
            #{ <<"priv-wallet">> => hb:wallet(), <<"store">> => [Store],
              <<"scheduling-mode">> => local_confirmation,
              <<"process-compute-on-schedule">> => false }),
    ok = hb_store:start([Store], #{}, Opts),
    Proc = dedupe_proc(Opts),
    ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
    {Opts, ProcID, Proc, start(ProcID, Proc, Opts), Store}.

wal_inner(Store) ->
    (small_store(Store))#{ <<"flush-every">> => 0, <<"batch-size">> => 1000000000 }.

wal_wrap(Inner) ->
    ?OJ:wrap(Inner, #{ <<"path">> => <<(maps:get(<<"name">>, Inner))/binary, "-export">>,
                       <<"fsync-ms">> => 600000, <<"checkpoint-ms">> => 600000 }).

wal_journal(Store) ->
    hb_util:list(maps:get(<<"name">>, maps:get(<<"inner">>, Store))) ++ "-journal".

%% A copy of the inner store's data file: what its last commit left on disk.
wal_snapshot(Store) ->
    Dir = hb_util:list(maps:get(<<"name">>, maps:get(<<"inner">>, Store))),
    {ok, Bin} = file:read_file(filename:join(Dir, "data.mdb")),
    Bin.

%% @doc The disk a crash leaves, as a new store on new paths: the inner
%% store's data file `Snap', and the journal. After a `power' loss each
%% segment keeps what a sync covered, with the zero fill a host crash leaves
%% after an open one, and a segment no sync covered is gone; after a `kill'
%% (the OS survives) every byte written is there.
wal_crash_image(Store, Snap, Mode, Tag) ->
    JDir = wal_journal(Store),
    Inner = wal_inner(hb_test_utils:test_store(hb_store_lmdb, Tag)),
    Dir = hb_util:list(maps:get(<<"name">>, Inner)),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    ok = file:write_file(filename:join(Dir, "data.mdb"), Snap),
    NewJ = Dir ++ "-journal",
    ok = filelib:ensure_dir(filename:join(NewJ, "x")),
    {ok, Names} = file:list_dir(JDir),
    lists:foreach(
        fun(Name) ->
            {ok, Bin} = file:read_file(filename:join(JDir, Name)),
            Seg =
                case string:split(Name, "-") of
                    [K, Rest] when K == "seg"; K == "open" ->
                        {K, list_to_integer(hd(string:split(Rest, ".log")))};
                    _ -> other
                end,
            Kept =
                case {Mode, Seg} of
                    {kill, _} -> Bin;
                    {power, other} -> Bin;
                    {power, {Kind, N}} ->
                        case ets:lookup(hb_store_offsite_journal_synced, {JDir, N}) of
                            [] -> none;
                            [{_, Size}] ->
                                Synced = binary:part(Bin, 0, min(Size, byte_size(Bin))),
                                case Kind of
                                    "open" -> <<Synced/binary, 0:(8 * 4096)>>;
                                    "seg" -> Synced
                                end
                        end
                end,
            case Kept of
                none -> ok;
                _ -> ok = file:write_file(filename:join(NewJ, Name), Kept)
            end
        end,
        Names),
    wal_wrap(Inner).

%% @doc Start a server on the image. Every confirmed `{Msg, Slot}' must be
%% there, with that message; the assignments run without a gap from the
%% first slot to the server's current one, with no message twice; and the
%% next message is assigned the slot after. Returns the server's current
%% slot before that message.
wal_check(Image, Opts0, ProcID, Proc, First, Confirmed) ->
    Opts = Opts0#{ <<"store">> => [Image] },
    ok = hb_store:start([Image], #{}, Opts),
    Server = start(ProcID, Proc, Opts),
    #{ current := Current } = info(Server),
    Read =
        fun(S) ->
            {ok, A} = dev_scheduler_cache:read(ProcID, S, Opts),
            ids(hb_maps:get(<<"body">>, A, #{}, Opts), Opts)
        end,
    [ ?assertEqual({S, ids(M, Opts)}, {S, Read(S)}) || {M, S} <- Confirmed ],
    ?assert(Current >= lists:max([ S || {_, S} <- Confirmed ])),
    Slots = lists:sort([ hb_util:int(S) || S <- dev_scheduler_cache:list(ProcID, Opts) ]),
    ?assertEqual(lists:seq(First, Current), [ S || S <- Slots, S >= First ]),
    Bodies = [ Read(S) || S <- lists:seq(First, Current) ],
    ?assertEqual(length(Bodies), length(lists:usort(Bodies))),
    [ begin
        {ok, A} = dev_scheduler_cache:read(ProcID, S, Opts),
        assert_signed_by_scheduler(A, Opts)
      end
    || S <- lists:seq(First, Current) ],
    Next = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => <<"next">> }, Opts),
    ?assertEqual(Current + 1, slot_of(schedule(Server, Next))),
    exit(Server, kill),
    timer:sleep(100),
    Current.

wal_msgs(Opts, From, To) ->
    [ hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => I }, Opts)
    || I <- lists:seq(From, To) ].

wal_confirm(Server, Msgs) -> [ {M, slot_of(schedule(Server, M))} || M <- Msgs ].

%% Confirm four slots, checkpoint (the image's inner store is this one), then
%% confirm six more, which only the journal holds.
wal_setup(Tag) -> wal_setup(Tag, rsa).
wal_setup(Tag, KeyType) ->
    {Opts, ProcID, Proc, Server, Store} = wal_server(Tag, KeyType),
    #{ current := C } = info(Server),
    Before = wal_confirm(Server, wal_msgs(Opts, 1, 4)),
    ?assertMatch({_, _}, ?OJ:checkpoint_now(Store)),
    Snap = wal_snapshot(Store),
    After = wal_confirm(Server, wal_msgs(Opts, 5, 10)),
    {Opts, ProcID, Proc, Server, Store, C + 1, Before ++ After, Snap}.

%% Two more requests, whose round is still syncing at the crash.
wal_in_flight(Server, Opts) ->
    Abort = scheduler_time() + ?DEFAULT_TIMEOUT,
    [ Server ! {schedule, M, self(), Abort} || M <- wal_msgs(Opts, 11, 12) ],
    timer:sleep(300).

%% @doc (1) A power loss: the inner store is back at its checkpoint and the
%% journal keeps only what was synced. Every confirmed slot is restored, in
%% order, and nothing of the round in flight: the server goes on at the slot
%% after the last confirmed one.
wal_power_loss_keeps_every_confirmed_slot_test_() ->
    {timeout, 120, fun() -> wal_power_loss(<<"wal-power">>, rsa) end}.

%% @doc (1) with an Ed25519 scheduling key (`scheduler-key-type').
wal_power_loss_ed25519_test_() ->
    {timeout, 120, fun() -> wal_power_loss(<<"wal-power-ed">>, ?EDDSA_KEY_TYPE) end}.

wal_power_loss(Tag, KeyType) ->
        {Opts, ProcID, Proc, Server, Store, First, Confirmed, Snap} = wal_setup(Tag, KeyType),
        Image =
            with_sync_delay(1500, fun() ->
                wal_in_flight(Server, Opts),
                I = wal_crash_image(Store, Snap, power, <<Tag/binary, "-img">>),
                exit(Server, kill),
                I
            end),
        timer:sleep(100),
        ?assertEqual(lists:max([ S || {_, S} <- Confirmed ]),
            wal_check(Image, Opts, ProcID, Proc, First, Confirmed)).

%% @doc (2) A `kill -9' of the node mid-round: the journal keeps every byte
%% written, the round's own included. Every confirmed slot is restored; the
%% round's may be too (its `flushed' marker was written), never twice.
wal_kill_mid_round_keeps_every_confirmed_slot_test_() ->
    {timeout, 120, fun() -> wal_kill_mid_round(<<"wal-kill">>, rsa) end}.

%% @doc (2) with an Ed25519 scheduling key (`scheduler-key-type').
wal_kill_mid_round_ed25519_test_() ->
    {timeout, 120, fun() -> wal_kill_mid_round(<<"wal-kill-ed">>, ?EDDSA_KEY_TYPE) end}.

wal_kill_mid_round(Tag, KeyType) ->
        {Opts, ProcID, Proc, Server, Store, First, Confirmed, Snap} = wal_setup(Tag, KeyType),
        Image =
            with_sync_delay(1500, fun() ->
                wal_in_flight(Server, Opts),
                I = wal_crash_image(Store, Snap, kill, <<Tag/binary, "-img">>),
                exit(Server, kill),
                I
            end),
        timer:sleep(100),
        wal_check(Image, Opts, ProcID, Proc, First, Confirmed).

%% @doc (3) A crash in the middle of the replay itself, after part of it was
%% committed: the start after it replays again and ends the same.
wal_crash_during_replay_test_() ->
    {timeout, 120, fun() ->
        {Opts, ProcID, Proc, Server, Store, First, Confirmed, Snap} = wal_setup(<<"wal-replay">>),
        Image = wal_crash_image(Store, Snap, power, <<"wal-replay-img">>),
        exit(Server, kill),
        timer:sleep(100),
        persistent_term:put({?OJ, replay_crash_after}, 2),
        try ok = hb_store:start([Image], #{}, Opts)
        after persistent_term:erase({?OJ, replay_crash_after})
        end,
        % The replay stopped short: the last confirmed slot is not there.
        LastSlot = lists:max([ S || {_, S} <- Confirmed ]),
        Path = <<"~scheduler@1.0/assignments/", ProcID/binary, "/",
                 (integer_to_binary(LastSlot))/binary>>,
        ?assertMatch({error, _},
            hb_store:read([maps:get(<<"inner">>, Image)], Path, #{})),
        Again = wal_crash_image(Image, wal_snapshot(Image), kill, <<"wal-replay-img2">>),
        wal_check(Again, Opts, ProcID, Proc, First, Confirmed)
    end}.

%% @doc (4) A crash in the middle of a checkpoint: after its synced commit,
%% with its record written but not renamed into place. The inner store is
%% then as of that commit, or, had the crash come before the commit, as of
%% the last checkpoint; and a record a crash tore is no record. Each start
%% replays from the last whole record and restores every confirmed slot.
wal_crash_during_checkpoint_test_() ->
    {timeout, 180, fun() ->
        {Opts, ProcID, Proc, Server, Store, First, Confirmed, Snap} = wal_setup(<<"wal-ckpt">>),
        #{ shipper := #{ durable := Durable } } = ?OJ:status(Store),
        persistent_term:put({?OJ, checkpoint_crash}, after_tmp),
        try ?assertEqual(Durable, ?OJ:checkpoint_now(Store))
        after persistent_term:erase({?OJ, checkpoint_crash})
        end,
        exit(Server, kill),
        timer:sleep(100),
        JDir = wal_journal(Store),
        ?assert(filelib:is_regular(filename:join(JDir, "durable.shipper.tmp"))),
        Committed = wal_snapshot(Store),
        Before = wal_crash_image(Store, Snap, power, <<"wal-ckpt-before">>),
        wal_check(Before, Opts, ProcID, Proc, First, Confirmed),
        After = wal_crash_image(Store, Committed, power, <<"wal-ckpt-after">>),
        wal_check(After, Opts, ProcID, Proc, First, Confirmed),
        Torn = wal_crash_image(Store, Snap, power, <<"wal-ckpt-torn">>),
        ok = file:write_file(filename:join(wal_journal(Torn), "durable"), <<131, 104, 3, 0, 0>>),
        wal_check(Torn, Opts, ProcID, Proc, First, Confirmed)
    end}.

%% @doc A scheduling key of its own signs a process's uploads, and the node's
%% own key pays for them unless `scheduler-upload-paid-by' names a payer.
upload_paid_by_node_key_test() ->
    Node = ar_wallet:new(),
    Sched = ar_wallet:new(?EDDSA_KEY_TYPE),
    Opts = #{ <<"priv-wallet">> => Node },
    Signing = signer_opts([Sched], Opts),
    ?assertEqual(Sched, maps:get(<<"priv-wallet">>, Signing)),
    ?assertEqual(hb_util:human_id(ar_wallet:to_address(Node)),
        maps:get(<<"scheduler-upload-paid-by">>, Signing)),
    Funded = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertEqual(Funded, maps:get(<<"scheduler-upload-paid-by">>,
        signer_opts([Sched], Opts#{ <<"scheduler-upload-paid-by">> => Funded }))).

%%% The archived set is closed under "sends to" (`dev_scheduler_uploader').

%% Options of a node that fingerprints `Listed' (a fun of the processes'
%% IDs), and the started servers of `N' local processes, by ID. Nothing is
%% posted: no bundler answers and no window falls due within a test.
closure_setup(Tag, N, Listed) -> closure_setup(Tag, N, Listed, #{}).
closure_setup(Tag, N, Listed, Extra) ->
    Store = small_store(hb_test_utils:test_store(hb_store_lmdb, Tag)),
    Base = Extra#{ <<"priv-wallet">> => hb:wallet(), <<"store">> => [Store],
        <<"scheduling-mode">> => local_confirmation,
        <<"process-compute-on-schedule">> => false,
        <<"scheduler-upload-spawns">> => false,
        <<"scheduler-upload-url">> => <<"http://127.0.0.1:1">>,
        <<"scheduler-fingerprint-latency-ms">> => 3600000 },
    ok = hb_store:start([Store], #{}, Base),
    Procs = [ dedupe_proc(Base) || _ <- lists:seq(1, N) ],
    IDs = [ hb_util:human_id(hb_message:id(P, all, Base)) || P <- Procs ],
    Opts = Base#{ <<"scheduler-fingerprint-processes">> => Listed(IDs) },
    [ start(ID, P, Opts) || {ID, P} <- lists:zip(IDs, Procs) ],
    {Opts, IDs}.

%% Schedule a push from local process `From' on `To', admitted at the door
%% as one this node's deliverer signed (`local').
push(From, To, Opts) ->
    Msg = hb_message:commit(#{
        <<"type">> => <<"Message">>, <<"target">> => To,
        <<"from-process">> => From, <<"from-slot">> => rand:uniform(1 bsl 30),
        <<"from-outbox-key">> => <<"1">>, <<"from-entry">> => From,
        <<"from-scheduler">> => test_scheduler(Opts) }, Opts, <<"httpsig@1.0">>),
    {ok, Admitted} = dev_scheduler_admission:admit(To, Msg, Opts),
    ?assertEqual(<<"local">>,
        maps:get(<<"admit-policy">>, dev_scheduler_admission:keys(Admitted, Opts))),
    ?assertMatch(#{ <<"slot">> := _ },
        schedule(dev_scheduler_registry:find(To, false, Opts), Admitted)).

joined(ID, Opts) -> dev_scheduler_uploader:mode(ID, Opts) =:= fingerprint.

%% `ID''s running server, once it has an uploader.
uploading(ID, Opts) ->
    case dev_scheduler_registry:find(ID, false, Opts) of
        Pid when is_pid(Pid) -> is_pid(maps:get(uploader, info(Pid)));
        _ -> false
    end.

eventually(Fun) -> eventually(Fun, 200).
eventually(Fun, 0) -> ?assert(Fun());
eventually(Fun, N) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(50), eventually(Fun, N - 1)
    end.

%% A sender into a fingerprinted process joins in the slot's own write: it is
%% fingerprinted once the push is confirmed, and its running server starts
%% an uploader. A sender into an unlisted process does not join.
sender_into_archived_process_joins_test_() ->
    {timeout, 60, fun() ->
        {Opts, [P, Q, D]} = closure_setup(<<"closure-joins">>, 3, fun([P, _, _]) -> [P] end),
        ?assertNot(uploading(D, Opts)),
        push(D, Q, Opts),
        ?assertNot(joined(D, Opts)),
        push(D, P, Opts),
        ?assert(joined(D, Opts)),
        eventually(fun() -> uploading(D, Opts) end),
        ?assertNot(joined(Q, Opts))
    end}.

%% With `scheduler-publish-remote' false nothing is uploaded, and nobody joins.
no_publish_no_closure_test_() ->
    {timeout, 60, fun() ->
        {Opts, [P, D]} = closure_setup(<<"closure-off">>, 2, fun([P, _]) -> [P] end,
            #{ <<"scheduler-publish-remote">> => false }),
        ?assertNot(uploading(P, Opts)),
        push(D, P, Opts),
        ?assertNot(joined(D, Opts))
    end}.

%% E -> D -> P: once D joined, a sender into D joins too.
closure_is_transitive_test_() ->
    {timeout, 60, fun() ->
        {Opts, [P, D, E]} = closure_setup(<<"closure-transitive">>, 3, fun([P, _, _]) -> [P] end),
        push(D, P, Opts),
        eventually(fun() -> uploading(D, Opts) end),
        push(E, D, Opts),
        ?assert(joined(E, Opts))
    end}.

%% A sender into a process's history joins with it: E sent to D before D
%% sent to P. D's uploader scans D's earlier slots, E joins, and E's server,
%% stopped meanwhile, is started again with its uploader.
closure_reaches_history_test_() ->
    {timeout, 60, fun() ->
        {Opts, [P, D, E]} = closure_setup(<<"closure-history">>, 3, fun([P, _, _]) -> [P] end),
        push(E, D, Opts),
        ?assertNot(joined(E, Opts)),
        stop(dev_scheduler_registry:find(E, false, Opts)),
        eventually(fun() -> dev_scheduler_registry:find(E, false, Opts) =:= not_found end),
        push(D, P, Opts),
        eventually(fun() -> joined(E, Opts) end),
        eventually(fun() -> uploading(E, Opts) end)
    end}.

%% A slot the sender scan cannot read stops it there: the scan does not pass
%% it, so its sender is not missed for good. Here E's push into D is the slot
%% that cannot be read when D joins; once it reads again (on a node: the
%% share answers) D's next uploader scans it and E joins.
closure_stops_at_an_unreadable_slot_test_() ->
    {timeout, 60, fun() ->
        {Opts, [P, D, E]} = closure_setup(<<"closure-unreadable">>, 3, fun([P, _, _]) -> [P] end),
        push(E, D, Opts),
        {Slot, _} = dev_scheduler_cache:latest(D, Opts),
        [Store] = hb_opts:get(store, [], Opts),
        ok = hb_store:flush([Store], Opts),
        #{ <<"db">> := DB } = hb_store:find(Store),
        Key = <<"~scheduler@1.0/assignments/", D/binary, "/", (integer_to_binary(Slot))/binary>>,
        {ok, Row} = elmdb:get(DB, Key),
        {ok, _} = elmdb:delete_batch(DB, [Key]),
        ?assertEqual(not_found, dev_scheduler_cache:read(D, Slot, Opts)),
        push(D, P, Opts),
        Swept = fun() ->
            case hb_store:read([Store], #{ <<"read">> => hb_archive:progress_path(D, <<"swept">>),
                    <<"exact">> => true }, Opts) of
                {ok, V} -> hb_util:int(V);
                _ -> -1
            end
        end,
        eventually(fun() -> uploading(D, Opts) end),
        eventually(fun() -> Swept() =:= Slot - 1 end),
        timer:sleep(200),
        ?assertEqual(Slot - 1, Swept()),
        ?assertNot(joined(E, Opts)),
        % The slot reads again, and D's next uploader scans on from it.
        ok = elmdb:put_batch(DB, [{Key, Row}]),
        ok = hb_store:flush([Store], Opts),
        stop(dev_scheduler_registry:find(D, false, Opts)),
        eventually(fun() -> dev_scheduler_registry:find(D, false, Opts) =:= not_found end),
        ok = dev_scheduler_uploader:wake(D, Opts),
        eventually(fun() -> joined(E, Opts) end),
        eventually(fun() -> Swept() >= Slot end)
    end}.

%% A slot an operator recorded as lost (`hb_archive:record_lost/4', after
%% looking everywhere it could be) is passed: said as an error, its sender
%% unknown, and the scan goes on past it instead of waiting for it forever.
%% Nothing but such a record lets it pass.
closure_passes_a_recorded_loss_test_() ->
    {timeout, 60, fun() ->
        {Opts, [P, D, E]} = closure_setup(<<"closure-lost">>, 3, fun([P, _, _]) -> [P] end),
        push(E, D, Opts),
        {Slot, _} = dev_scheduler_cache:latest(D, Opts),
        push(E, D, Opts),
        [Store] = hb_opts:get(store, [], Opts),
        ok = hb_store:flush([Store], Opts),
        #{ <<"db">> := DB } = hb_store:find(Store),
        Key = <<"~scheduler@1.0/assignments/", D/binary, "/", (integer_to_binary(Slot))/binary>>,
        {ok, _} = elmdb:delete_batch(DB, [Key]),
        ok = hb_archive:record_lost(D, Slot, <<"test: deleted on purpose">>, Opts),
        push(D, P, Opts),
        Swept = fun() ->
            case hb_store:read([Store], #{ <<"read">> => hb_archive:progress_path(D, <<"swept">>),
                    <<"exact">> => true }, Opts) of
                {ok, V} -> hb_util:int(V);
                _ -> -1
            end
        end,
        % Past the lost slot, and E joins from the slot after it.
        eventually(fun() -> Swept() > Slot end),
        eventually(fun() -> joined(E, Opts) end)
    end}.

