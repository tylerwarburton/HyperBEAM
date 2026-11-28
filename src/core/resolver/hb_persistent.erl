%%% @doc Creates and manages long-lived AO-Core resolution processes.
%%% These can be useful for situations where a message is large and expensive
%%% to serialize and deserialize, or when executions should be deliberately
%%% serialized to avoid parallel executions of the same computation. This 
%%% module is called during the core `hb_ao' execution process, so care
%%% must be taken to avoid recursive spawns/loops.
%%% 
%%% Built using the `pg' module, which is a distributed Erlang process group
%%% manager.

-module(hb_persistent).
-export([start_monitor/0, start_monitor/1, stop_monitor/1]).
-export([find_or_register/3, unregister_notify/4, await/4, await/5, notify/4]).
-export([group/3, start_worker/3, start_worker/2, forward_work/2, forward_work/3]).
-export([outside_worker/1]).

%% How many times `find_or_register/3' retries a lost registration race.
-define(REGISTER_ATTEMPTS, 8).
-export([default_grouper/3, default_worker/3, default_await/5]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%% @doc Ensure that the `pg' module is started.
start() -> hb_name:start().

%% @doc Start a monitor that prints the current members of the group every
%% n seconds.
start_monitor() ->
    start_monitor(global).
start_monitor(Group) ->
	start_monitor(Group, #{}).
start_monitor(Group, Opts) ->
    start(),
    ?event({worker_monitor, {start_monitor, Group, hb_name:all()}}),
    spawn(fun() -> do_monitor(Group, #{}, Opts) end).

stop_monitor(PID) ->
    PID ! stop.

do_monitor(Group, Last, Opts) ->
    Groups = lists:map(fun({Name, _}) -> Name end, hb_name:all()),
    New =
        hb_maps:from_list(
            lists:map(
                fun(G) ->
                    Pid = hb_name:lookup(G),
                    {
                        G,
                        #{
                            pid => Pid,
                            messages =>
                                case Pid of
                                    undefined -> 0;
                                    _ ->
                                        length(
                                            element(2,
                                                erlang:process_info(Pid, messages)
                                            )
                                        )
                                end
                        }
                            
                    }
                end,
                case Group of
                    global -> Groups;
                    TargetGroup ->
                        case lists:member(TargetGroup, Groups) of
                            true -> [TargetGroup];
                            false -> []
                        end
                end
            )
        ),
    Delta =
        hb_maps:filter(
            fun(G, NewState) ->
                case hb_maps:get(G, Last, []) of
                    NewState -> false;
                    _ -> true
                end
            end,
            New,
			Opts
        ),
    case hb_maps:size(Delta, Opts) of
        0 -> ok;
        Deltas ->
            io:format(standard_error, "== Sitrep ==> ~p named processes. ~p changes. ~n",
                [hb_maps:size(New, Opts), Deltas]),
            hb_maps:map(
                fun(G, #{pid := P, messages := Msgs}) ->
                    io:format(standard_error, "[~p: ~p] #M: ~p~n", [G, P, Msgs])
                end,
                Delta,
				Opts
            ),
            io:format(standard_error, "~n", [])
    end,
    timer:sleep(1000),
    receive stop -> stopped
    after 0 -> do_monitor(Group, New, Opts)
    end.

%% @doc Register the process to lead an execution if none is found, otherwise
%% signal that we should await resolution. When `await-inprogress' is
%% explicitly disabled (the common case for internal/recursive resolves) we
%% skip the grouper dispatch entirely: the leader short-circuit below would
%% discard the computed group name anyway.
find_or_register(_Base, _Req, #{ <<"await-inprogress">> := false }) ->
    {leader, ungrouped_exec};
find_or_register(Base, Req, Opts) ->
    find_or_register(group(Base, Req, Opts), Base, Req, Opts).
find_or_register(ungrouped_exec, _Base, _Req, _Opts) ->
    {leader, ungrouped_exec};
find_or_register(GroupName, _Base, _Req, Opts) ->
    case hb_opts:get(await_inprogress, false, Opts) of
        false -> {leader, GroupName};
        _ -> find_or_register_group(GroupName, Opts, ?REGISTER_ATTEMPTS)
    end.

%% @doc Find the live leader of a group, or register as it. A lost
%% registration race is retried, bounded: the bound only guards against a name
%% that churns on every attempt, which then runs unserialised. The leader is
%% returned with the group name it is registered under, which is the only name
%% its `receive' matches (see `await/5').
find_or_register_group(GroupName, _Opts, 0) ->
    ?event({register_attempts_exhausted, {group, GroupName}}),
    {leader, ungrouped_exec};
find_or_register_group(GroupName, Opts, Attempts) ->
    Self = self(),
    case find_execution(GroupName, Opts) of
        {ok, Leader} when Leader =/= Self ->
            ?event({found_leader, GroupName, {leader, Leader}}),
            {wait, Leader, GroupName};
        {ok, Leader} when Leader =:= Self ->
            {infinite_recursion, GroupName};
        _ ->
            ?event({register_resolver, {group, GroupName}}),
            case register_groupname(GroupName, Opts) of
                ok -> {leader, GroupName};
                error ->
                    ?event({register_race_lost, {group, GroupName}}),
                    find_or_register_group(GroupName, Opts, Attempts - 1)
            end
    end.

%% @doc Unregister as the leader for an execution and notify waiting processes.
unregister_notify(ungrouped_exec, _Req, _Res, _Opts) -> ok;
unregister_notify(GroupName, Req, Res, Opts) ->
    % When this execution is about to hand its state to a worker, keep the
    % name: `start_worker/3' hands it to the worker directly. Unregistering
    % first left a gap in which a new request found no leader and started a
    % second execution of the same group.
    KeepForHandoff =
        not is_atom(GroupName) andalso
        case Res of
            {ok, Msg} when is_map(Msg) ->
                hb_opts:get(spawn_worker, false,
                    Opts#{ <<"prefer">> => local }) =/= false;
            _ -> false
        end,
    case KeepForHandoff of
        true -> ok;
        false -> unregister_groupname(GroupName, Opts)
    end,
    notify(GroupName, Req, Res, Opts).

%% @doc Find a group with the given name.
find_execution(Groupname, _Opts) ->
    start(),
    case hb_name:lookup(Groupname) of
        undefined -> not_found;
        Pid -> {ok, Pid}
    end.

%% @doc Calculate the group name for a Base and Req pair. Uses the Base's
%% `group' function if it is found in the `device_info', otherwise uses the
%% default. A device's grouper gets the base and the request without unsigned
%% commitments, as the device's functions do. The default grouper gets them as
%% they are.
group(Base, Req, Opts) ->
    case hb_maps:find(grouper, hb_device:device_info(Base, Opts), Opts) of
        {ok, Grouper} ->
            apply(
                Grouper,
                hb_device:truncate_args(Grouper,
                    [hb_ao:execution_input(Base, Opts),
                        hb_ao:execution_input(Req, Opts), Opts])
            );
        error -> default_grouper(Base, Req, Opts)
    end.

%% @doc Register for performing an AO-Core resolution.
register_groupname(Groupname, _Opts) ->
    ?event({registering_as, Groupname}),
    hb_name:register(Groupname).

%% @doc Unregister for being the leader on an AO-Core resolution.
unregister(Base, Req, Opts) ->
    start(),
    unregister_groupname(group(Base, Req, Opts), Opts).
unregister_groupname(Groupname, _Opts) ->
    ?event({unregister_resolver, {explicit, Groupname}}),
    hb_name:unregister(Groupname).

%% @doc If there was already an Erlang process handling this execution,
%% we should register with them and wait for them to notify us of
%% completion.
await(Worker, Base, Req, Opts) ->
    await(Worker, group(Base, Req, Opts), Base, Req, Opts).

%% @doc Wait on a leader under the group name it is registered under.
%% Re-deriving the name here can give a different one (a grouper may depend on
%% what the cache holds), and a request sent under a name the leader does not
%% `receive' sits in its mailbox while the caller waits.
await(Worker, GroupName, Base, Req, Opts) ->
    % Get the device's await function, if it exists.
    Info = hb_device:device_info(Base, Opts),
    AwaitFun = hb_maps:get(await, Info, fun default_await/5, Opts),
    % set monitor to a worker, so we know if it exits
    Ref = erlang:monitor(process, Worker),
    % A device whose await function sends its own request (`await_sends')
    % decides what goes to the worker; every other gets the whole request.
    case hb_maps:get(await_sends, Info, false, Opts) of
        true -> ok;
        _ -> Worker ! {resolve, self(), GroupName, Req, Opts}
    end,
    Res =
        case find_execution(GroupName, Opts) of
            {ok, Worker} -> AwaitFun(Worker, GroupName, Base, Req, Opts);
            _ -> {error, leader_died}
        end,
    % Drop the monitor and any `DOWN' it delivered: a later await on the same
    % worker would otherwise read it as the death of its own leader.
    erlang:demonitor(Ref, [flush]),
    Res.

%% @doc Default await function that waits for a resolution from a worker.
default_await(Worker, GroupName, Base, Req, Opts) ->
    % Wait for the result.
    receive
        {resolved, _, GroupName, Req, Res} ->
            worker_event(GroupName, {resolved_await, Res}, Base, Req, Opts),
            Res;
        {'DOWN', _R, process, Worker, Reason} ->
            ?event(
                {leader_died,
                    {group, GroupName},
                    {leader, Worker},
                    {reason, Reason},
                    {request, Req}
                }
            ),
            {error, leader_died}
    end.

%% @doc Check our inbox for processes that are waiting for the resolution
%% of this execution. Comes in two forms:
%% 1. Notify on group name alone.
%% 2. Notify on group name and Req.
notify(GroupName, Req, Res, Opts) ->
    case is_binary(GroupName) of
        true ->
            ?event({notifying_all, {group, GroupName}});
        false ->
            ok
    end,
    receive
        {resolve, Listener, GroupName, Req, _ListenerOpts} ->
            ?event({notifying_listener, {listener, Listener}, {group, GroupName}}),
            send_response(Listener, GroupName, Req, Res),
            notify(GroupName, Req, Res, Opts)
    after 0 ->
        ?event(finished_notify),
        ok
    end.

%% @doc Forward requests to a newly delegated execution process.
forward_work(NewPID, Opts) ->
    forward_work(NewPID, '_', Opts).

%% @doc Forward requests for `GroupName' to a newly delegated execution
%% process. Requests for any other group stay in our mailbox: this process may
%% lead other resolutions, and a worker only receives messages tagged with its
%% own group, so anything else forwarded to it would wait there forever.
%% `'_'' forwards every request.
forward_work(NewPID, GroupName, Opts) ->
    Gather =
        fun Gather() ->
            receive
                Req = {resolve, _, G, _, _}
                        when GroupName =:= '_' orelse G =:= GroupName ->
                    [Req | Gather()];
                Need = {need, G}
                        when GroupName =:= '_' orelse G =:= GroupName ->
                    % A waiter's wakeup (`dev_process_worker'): it belongs
                    % to the worker, never to this process's mailbox.
                    [Need | Gather()]
            after 0 -> []
            end
        end,
    ToForward = Gather(),
    lists:foreach(
        fun(Req) ->
            NewPID ! Req
        end,
        ToForward
    ),
    case length(ToForward) > 0 of
        true ->
            ?event({fwded, {reqs, length(ToForward)}, {pid, NewPID}}, Opts);
        false -> ok
    end,
    ok.

%% @doc Helper function that wraps responding with a new Res.
send_response(Listener, GroupName, Req, Res) ->
    ?event(worker,
        {send_response,
            {listener, Listener},
            {group, GroupName}
        }
    ),
    Listener ! {resolved, self(), GroupName, Req, Res}.

%% @doc The options for work a worker starts on behalf of ANOTHER process: a
%% delivery it makes, the scheduler server that delivery starts, and that
%% server's follower. `start_worker' sets `is-worker' and `allow-infinite' in
%% a worker's options and the process worker turns `process-workers' and
%% caching off (`dev_process_worker:server_opts/1'). Inherited by another
%% process they say "you are a worker and workers are off", so its computes
%% never reach its own worker and run inline from the newest snapshot: an
%% order-book vault reached through its pairs' deliveries executed 74 slots
%% for every slot it advanced. Each of those keys goes back to the node's.
outside_worker(Opts) ->
    Keys = [<<"is-worker">>, <<"allow-infinite">>, <<"process-workers">>, <<"cache-control">>],
    Node = hb_http_server:get_opts(Opts),
    maps:merge(maps:without(Keys, Opts), maps:with(Keys, Node)).

%% @doc Start a worker process that will keep a message in memory for
%% future executions.

start_worker(Msg, Opts) ->
    start_worker(group(Msg, undefined, Opts), Msg, Opts).
start_worker(_, NotMsg, _) when not is_map(NotMsg) -> not_started;
start_worker(GroupName, Msg, Opts) ->
    start(),
    Parent = self(),
    ?event(worker_spawns,
        {starting_worker, {group, GroupName}, {msg, Msg}, {opts, Opts}}
    ),
    WorkerPID = spawn(
        fun() ->
            % If the device's `device_info' contains a `worker' function we
            % use that instead of the default implementation.
            WorkerFun =
                hb_maps:get(
                    worker,
                    hb_device:device_info(Msg, Opts),
                    Def = fun default_worker/3,
					Opts
                ),
            ?event(worker,
                {new_worker,
                    {group, GroupName},
                    {default_server, WorkerFun == Def},
                    {default_group,
                        default_grouper(Msg, undefined, Opts) == GroupName
                    }
                }
            ),
            % Call the worker function, unsetting the option
            % to avoid recursive spawns.
            register_groupname(GroupName, Opts),
            apply(
                WorkerFun,
                hb_device:truncate_args(
                    WorkerFun,
                    [
                        GroupName,
                        Msg,
                        hb_maps:merge(Opts, #{
                            <<"is-worker">> => true,
                            <<"spawn-worker">> => false,
                            <<"allow-infinite">> => true
                        },
						Opts)
                    ]
                )
            )
        end
    ),
    % The resolution spawning this worker still holds the group name (see
    % `unregister_notify/4'): pass it straight to the worker.
    case hb_name:lookup(GroupName) of
        Parent when not is_atom(GroupName) ->
            ok = hb_name:handoff(GroupName, Parent, WorkerPID);
        _ -> ok
    end,
    WorkerPID.

%% @doc A server function for handling persistent executions. 
default_worker(GroupName, Base, Opts) ->
    Timeout = hb_opts:get(worker_timeout, 10000, Opts),
    worker_event(GroupName, default_worker_waiting_for_req, Base, undefined, Opts),
    receive
        {resolve, Listener, GroupName, Req, ListenerOpts} ->
            ?event(worker,
                {work_received,
                    {listener, Listener},
                    {group, GroupName}
                }
            ),
            Res =
                hb_ao:resolve(
                    Base,
                    Req,
                    hb_maps:merge(ListenerOpts, Opts, Opts)
                ),
            send_response(Listener, GroupName, Req, Res),
            notify(GroupName, Req, Res, Opts),
            case hb_opts:get(static_worker, false, Opts) of
                true ->
                    % Reregister for the existing group name.
                    register_groupname(GroupName, Opts),
                    default_worker(GroupName, Base, Opts);
                false ->
                    % Register for the new (Base) group.
                    case Res of
                        {ok, NewBase} when is_map(NewBase) ->
                            NewGroupName = group(NewBase, undefined, Opts),
                            register_groupname(NewGroupName, Opts),
                            default_worker(NewGroupName, NewBase, Opts);
                        _ ->
                            % If the result is not ok, we should either ignore
                            % the error and stay on the existing group,
                            % or throw it.
                            case hb_opts:get(error_strategy, ignore, Opts) of
                                ignore ->
                                    register_groupname(GroupName, Opts),
                                    default_worker(GroupName, Base, Opts);
                                throw -> throw(Res)
                            end
                    end
            end
    after Timeout ->
        % We have hit the in-memory persistence timeout. Check whether the
        % device has shutdown procedures (for example, writing in-memory
        % state to the cache).
        unregister(Base, undefined, Opts)
    end.

%% @doc Create a group name from a base and a request. If both have commitments
%% and contain no signed message, the group is `BaseID/ReqID', followed by the
%% hash of their private elements when they have any: the path at which the
%% cache links their result. `hb_ao' commits the base and the request before it
%% groups them, so their IDs are read from those commitments. Otherwise, the
%% group is the SHA-256 of the base and the request as they are, as an integer.
default_grouper(Base, Req, Opts) ->
    %?event({calculating_default_group_name, {base, Base}, {req, Req}}),
    case hb_opts:get(await_inprogress, true, Opts) of
        true ->
            case has_commitments(Base) andalso has_commitments(Req) andalso
                    is_recursively_unsigned(Base, Opts) andalso
                    is_recursively_unsigned(Req, Opts) of
                true ->
                    <<
                        (hb_message:id(Base, all, Opts))/binary,
                        "/",
                        (hb_message:id(Req, all, Opts))/binary,
                        (priv_hash(Base, Req, Opts))/binary
                    >>;
                false ->
                    binary:decode_unsigned(
                        hb_crypto:sha256(
                            term_to_binary(
                                {Base, Req},
                                [deterministic]
                            )
                        )
                    )
            end;
        _ -> ungrouped_exec
    end.

%% @doc Hash the private elements of a base and a request, so that two requests
%% that differ only in their private parts do not share one computation. A base
%% and a request without private elements add nothing to the group.
priv_hash(Base, Req, _Opts) ->
    Priv = {hb_private:from_message(Base), hb_private:from_message(Req)},
    case Priv of
        {BasePriv, ReqPriv} when map_size(BasePriv) =:= 0,
                map_size(ReqPriv) =:= 0 ->
            <<>>;
        _ ->
            <<"/", (hb_util:human_id(hb_crypto:sha256(
                term_to_binary(Priv, [deterministic]))))/binary>>
    end.

%% @doc Return whether a message has commitments.
has_commitments(#{ <<"commitments">> := _ }) -> true;
has_commitments(_Value) -> false.

%% @doc Return whether a value contains no signed message: no commitment in it
%% has a `committer'. A signed message keeps its ID when a key outside its
%% signature changes, and so does a message that contains it. Links are not
%% loaded: two messages with the same link read the same message for it.
is_recursively_unsigned(Msg, Opts) when is_map(Msg) ->
    not lists:any(
        fun(Commitment) ->
            hb_maps:is_key(<<"committer">>, Commitment, Opts)
        end,
        hb_maps:values(hb_maps:get(<<"commitments">>, Msg, #{}, Opts), Opts)
    ) andalso
        lists:all(
            fun({Key, Value}) ->
                hb_private:is_private(Key) orelse
                    is_recursively_unsigned(Value, Opts)
            end,
            maps:to_list(hb_message:uncommitted(Msg, Opts))
        );
is_recursively_unsigned(Values, Opts) when is_list(Values) ->
    lists:all(fun(Value) -> is_recursively_unsigned(Value, Opts) end, Values);
is_recursively_unsigned(_Value, _Opts) -> true.

%% @doc Log an event with the worker process. If we used the default grouper
%% function, we should also include the Base and Req in the event. If we did not,
%% we assume that the group name expresses enough information to identify the
%% request.
worker_event(Group, Data, Base, Req, Opts) when is_integer(Group) ->
    ?event(worker, {worker_event, Group, Data, {base, Base}, {req, Req}}, Opts);
worker_event(Group, Data, _, _, Opts) ->
    ?event(worker, {worker_event, Group, Data}, Opts).

%%% Tests

test_device() -> test_device(#{}).
test_device(Base) ->
    #{
        device_info =>
            fun() ->
                hb_maps:merge(
                    #{
                        grouper =>
                            fun(M1, _M2, _Opts) ->
                                erlang:phash2(M1)
                            end
                    },
                    Base
                )
            end,
        increment =>
            fun(M1, _M2) ->
                Count = hb_maps:get(<<"count">>, M1, 0, #{}),
                {ok, M1#{ <<"count">> => Count + 1 }}
            end,
        slow_key =>
            fun(_, #{ <<"wait">> := Wait }) ->
                ?event({slow_key_wait_started, Wait}),
                receive after Wait ->
                    {ok,
                        #{
                            waited => Wait,
                            pid => self(),
                            random_bytes =>
                                hb_util:encode(crypto:strong_rand_bytes(4))
                        }
                    }
                end
            end,
        self =>
            fun(M1, #{ <<"wait">> := Wait }) ->
                ?event({self_waiting, {wait, Wait}}),
                receive after Wait ->
                    ?event({self_returning, M1, {wait, Wait}}),
                    {ok, M1}
                end
            end
    }.

%% A worker's options, handed to another process, come back with the node's
%% worker settings: not a worker, workers on, the node's caching.
outside_worker_restores_node_settings_test() ->
    Ref = {outside_worker_test, make_ref()},
    persistent_term:put({hb_http_server, node_msg, Ref},
        #{ <<"process-workers">> => true, <<"http-server">> => Ref }),
    try
        Worker = #{ <<"http-server">> => Ref, <<"is-worker">> => true,
            <<"allow-infinite">> => true, <<"process-workers">> => false,
            <<"cache-control">> => [<<"no-store">>], <<"keep">> => 1 },
        Out = outside_worker(Worker),
        ?assertEqual(true, hb_opts:get(<<"process-workers">>, false, Out)),
        ?assertEqual(false, hb_opts:get(<<"is-worker">>, false, Out)),
        ?assertNot(maps:is_key(<<"cache-control">>, Out)),
        ?assertNot(maps:is_key(<<"allow-infinite">>, Out)),
        ?assertEqual(1, maps:get(<<"keep">>, Out))
    after
        persistent_term:erase({hb_http_server, node_msg, Ref})
    end.

spawn_test_client(Base, Req) ->
    spawn_test_client(Base, Req, #{}).
spawn_test_client(Base, Req, Opts) ->
    Ref = make_ref(),
    TestParent = self(),
    spawn_link(fun() ->
        ?event({new_concurrent_test_resolver, Ref, {executing, Req}}),
        Res = hb_ao:resolve(Base, Req, Opts),
        ?event({test_worker_got_result, Ref, {result, Res}}),
        TestParent ! {result, Ref, Res}
    end),
    Ref.

wait_for_test_result(Ref) ->
    receive {result, Ref, Res} -> Res end.

%% @doc Test merging and returning a value with a persistent worker.
deduplicated_execution_test() ->
    TestTime = 200,
    Base = #{ <<"device">> => test_device() },
    Req = #{ <<"path">> => <<"slow_key">>, <<"wait">> => TestTime },
    T0 = hb:now(),
    Ref1 = spawn_test_client(Base, Req),
    receive after 100 -> ok end,
    Ref2 = spawn_test_client(Base, Req),
    Res1 = wait_for_test_result(Ref1),
    Res2 = wait_for_test_result(Ref2),
    T1 = hb:now(),
    % Check the result is the same.
    ?assertEqual(Res1, Res2),
    % Check the time it took is less than the sum of the two test times.
    ?assert(T1 - T0 < (2*TestTime)).

%% @doc Use a result cached during election.
cached_before_election_test() ->
    Opts = #{
        <<"store">> => hb_test_utils:test_store(),
        <<"attested-store">> => hb_test_utils:test_store(),
        <<"cache-control">> => [<<"always">>],
        <<"await-inprogress">> => true
    },
    Base = #{ <<"device">> => test_device(#{
        grouper => fun(M1, M2, NodeOpts) ->
            hb_cache_control:maybe_store(M1, M2, <<"cached">>, M2, Opts),
            default_grouper(M1, M2, NodeOpts)
        end
    }) },
    ?assertEqual(
        {ok, <<"cached">>},
        hb_ao:resolve(
            Base,
            #{ <<"path">> => <<"self">>, <<"wait">> => 0 },
            Opts
        )
    ).

%% @doc Two bases that `phash2/1' gives one hash, with the same request, get
%% two group names: without commitments, and with the commitments that `hb_ao'
%% adds before it groups them. Two bases that differ only in a key outside the
%% signature of a message that they contain also get two group names.
default_grouper_collision_test() ->
    Opts =
        #{
            <<"await-inprogress">> => true,
            <<"priv-wallet">> => ar_wallet:new()
        },
    Req = #{ <<"path">> => <<"compute">> },
    Base1 = #{ <<"device">> => <<"test-device@1.0">>, <<"slot">> => 6916 },
    Base2 = Base1#{ <<"slot">> => 12406 },
    ?assertEqual(erlang:phash2({Base1, Req}), erlang:phash2({Base2, Req})),
    ?assertNotEqual(
        default_grouper(Base1, Req, Opts),
        default_grouper(Base2, Req, Opts)
    ),
    Group =
        fun(Base) ->
            group(
                hb_ao:normalize_input(Base, Opts),
                hb_ao:normalize_input(Req, Opts),
                Opts
            )
        end,
    ?assertNotEqual(Group(Base1), Group(Base2)),
    Signed = hb_message:commit(#{ <<"slot">> => 1 }, Opts),
    ?assertNotEqual(
        Group(Base1#{ <<"process">> => Signed }),
        Group(Base1#{ <<"process">> => Signed#{ <<"key">> => 1 } })
    ).

%% @doc Test spawning a default persistent worker.
persistent_worker_test() ->
    TestTime = 200,
    Base = #{ <<"device">> => test_device() },
    link(start_worker(Base, #{ <<"static-worker">> => true })),
    receive after 10 -> ok end,
    Req = #{ <<"path">> => <<"slow_key">>, <<"wait">> => TestTime },
    Res = #{ <<"path">> => <<"slow_key">>, <<"wait">> => trunc(TestTime*1.1) },
    Msg4 = #{ <<"path">> => <<"slow_key">>, <<"wait">> => trunc(TestTime*1.2) },
    T0 = hb:now(),
    Ref1 = spawn_test_client(Base, Req),
    Ref2 = spawn_test_client(Base, Res),
    Ref3 = spawn_test_client(Base, Msg4),
    Res1 = wait_for_test_result(Ref1),
    Res2 = wait_for_test_result(Ref2),
    Res3 = wait_for_test_result(Ref3),
    T1 = hb:now(),
    ?assertNotEqual(Res1, Res2),
    ?assertNotEqual(Res2, Res3),
    ?assert(T1 - T0 >= (3*TestTime)).

spawn_after_execution_test() ->
    ?event(<<"">>),
    TestTime = 500,
    Base = #{ <<"device">> => test_device() },
    Req = #{ <<"path">> => <<"self">>, <<"wait">> => TestTime },
    Res = #{ <<"path">> => <<"slow_key">>, <<"wait">> => trunc(TestTime*1.1) },
    Msg4 = #{ <<"path">> => <<"slow_key">>, <<"wait">> => trunc(TestTime*1.2) },
    T0 = hb:now(),
    Ref1 =
        spawn_test_client(
            Base,
            Req,
            #{
                <<"spawn-worker">> => true,
                <<"static-worker">> => true,
                <<"hashpath">> => ignore
            }
        ),
    receive after 10 -> ok end,
    Ref2 = spawn_test_client(Base, Res),
    Ref3 = spawn_test_client(Base, Msg4),
    Res1 = wait_for_test_result(Ref1),
    Res2 = wait_for_test_result(Ref2),
    Res3 = wait_for_test_result(Ref3),
    T1 = hb:now(),
    ?assertNotEqual(Res1, Res2),
    ?assertNotEqual(Res2, Res3),
    ?assert(T1 - T0 >= (3*TestTime)).

%% @doc A resolution that asks for a worker must leave one running once it
%% returns. `hb_ao:resolve/3' spawns the worker in its final stage, after
%% unregistering itself as leader, so the worker is the only thing that can
%% carry the execution's state past the end of the request.
spawn_worker_outlives_resolution_test() ->
    start(),
    Base = #{ <<"device">> => test_device() },
    Req = #{ <<"path">> => <<"slow_key">>, <<"wait">> => 50 },
    Opts =
        #{
            <<"spawn-worker">> => true,
            <<"static-worker">> => true,
            <<"hashpath">> => ignore
        },
    GroupName = group(Base, Req, Opts),
    ?assertNotEqual(ungrouped_exec, GroupName),
    {ok, _} = hb_ao:resolve(Base, Req, Opts),
    Worker = await_registration(GroupName, 100),
    ?assert(is_pid(Worker)),
    ?assert(erlang:is_process_alive(Worker)),
    exit(Worker, normal).

%% @doc An execution whose group name is the `ungrouped_exec' sentinel was
%% never registered under a name, so there is nothing for a later resolution to
%% find. Spawning a worker for it would leak a process per request, all
%% registered under the one sentinel.
ungrouped_execution_spawns_no_worker_test() ->
    start(),
    Base = #{ <<"device">> => test_device() },
    Req = #{ <<"path">> => <<"slow_key">>, <<"wait">> => 10 },
    Opts =
        #{
            <<"spawn-worker">> => true,
            <<"await-inprogress">> => false,
            <<"hashpath">> => ignore
        },
    {ok, _} = hb_ao:resolve(Base, Req, Opts),
    receive after 50 -> ok end,
    ?assertEqual(undefined, hb_name:lookup(ungrouped_exec)).

%% @doc A non-static worker must carry the state it just computed into the
%% next request, so that a sequence of resolutions accumulates rather than
%% each one restarting from the state the worker was spawned with.
worker_advances_state_between_requests_test() ->
    start(),
    GroupName = {?MODULE, make_ref()},
    Base =
        #{
            <<"device">> =>
                test_device(#{ grouper => fun(_, _, _) -> GroupName end })
        },
    Opts = #{ <<"hashpath">> => ignore },
    Worker = start_worker(GroupName, Base, Opts),
    Req = #{ <<"path">> => <<"increment">> },
    Worker ! {resolve, self(), GroupName, Req, Opts},
    First = await_resolution(GroupName),
    Worker ! {resolve, self(), GroupName, Req, Opts},
    Second = await_resolution(GroupName),
    ?assertEqual(1, hb_maps:get(<<"count">>, First, not_found, #{})),
    ?assertEqual(2, hb_maps:get(<<"count">>, Second, not_found, #{})),
    ?assert(erlang:is_process_alive(Worker)),
    exit(Worker, normal).

%% @doc Receive the result a worker sends back for a group.
await_resolution(GroupName) ->
    receive
        {resolved, _, GroupName, _, {ok, Res}} -> Res
    after 5000 ->
        throw(worker_sent_no_result)
    end.

%% @doc Wait for a group name to be claimed, returning the registered process.
await_registration(_GroupName, 0) -> undefined;
await_registration(GroupName, Retries) ->
    case hb_name:lookup(GroupName) of
        undefined ->
            receive after 10 -> ok end,
            await_registration(GroupName, Retries - 1);
        PID -> PID
    end.

%% @doc Regression: a request waiting on a leader is sent under the name the
%% leader is registered as, even when re-deriving the group would differ.
await_enqueues_under_registered_group_test() ->
    start(),
    GroupName = {?MODULE, make_ref()},
    Grouper =
        fun(_Base, _Req, GrouperOpts) ->
            case hb_maps:is_key(<<"force-message">>, GrouperOpts) of
                true -> ungrouped_exec;
                false -> GroupName
            end
        end,
    Base = #{ <<"device">> => test_device(#{ grouper => Grouper }) },
    Opts =
        #{
            <<"static-worker">> => true,
            <<"hashpath">> => ignore,
            <<"worker-timeout">> => 30000,
            <<"force-message">> => true
        },
    Worker = start_worker(GroupName, Base, Opts),
    ?assertEqual(Worker, await_registration(GroupName, 100)),
    Ref = spawn_test_client(Base, #{ <<"path">> => <<"increment">> }, Opts),
    receive
        {result, Ref, Res} ->
            ?assertMatch({ok, _}, Res),
            {ok, Msg} = Res,
            ?assertEqual(1, hb_maps:get(<<"count">>, Msg, not_found, Opts))
    after 2000 ->
        {messages, Stuck} = erlang:process_info(Worker, messages),
        erlang:error({request_hung, {group, GroupName}, {mailbox, Stuck}})
    end,
    exit(Worker, normal).

%% @doc Regression: a waiter whose leader dies re-elects a bounded number of
%% times, then answers with an error. Here every leader dies on the request it
%% is sent, after handing its name to a successor -- as a worker does that a
%% request crashes deterministically, with a new worker spawned for each retry.
%% The unbounded retry never returned and killed a leader per round.
leader_died_retries_are_bounded_test_() ->
    {timeout, 30, fun() ->
        start(),
        GroupName = {?MODULE, make_ref()},
        Base =
            #{
                <<"device">> =>
                    test_device(#{ grouper => fun(_, _, _) -> GroupName end })
            },
        Self = self(),
        First = spawn(fun() -> dying_leader(GroupName, Self, true) end),
        ?assertEqual(First, await_registration(GroupName, 100)),
        Ref =
            spawn_test_client(
                Base,
                #{ <<"path">> => <<"slow_key">>, <<"wait">> => 1 },
                #{ <<"await-inprogress">> => true, <<"spawn-worker">> => false }
            ),
        Res =
            receive {result, Ref, R} -> R
            after 5000 -> no_result_after_5s
            end,
        Deaths = count_leader_deaths(0),
        case hb_name:lookup(GroupName) of
            undefined -> ok;
            Last -> exit(Last, kill)
        end,
        hb_name:unregister(GroupName),
        ?assertMatch({error, #{ <<"status">> := 500 }}, Res),
        ?assertEqual(3, Deaths)
    end}.

dying_leader(GroupName, Parent, Register) ->
    case Register of
        true -> ok = hb_name:register(GroupName);
        false -> ok
    end,
    receive
        {resolve, _Listener, GroupName, _Req, _Opts} ->
            Next = spawn(fun() -> dying_leader(GroupName, Parent, false) end),
            ok = hb_name:handoff(GroupName, self(), Next),
            Parent ! leader_died,
            exit(crashed_on_request)
    end.

count_leader_deaths(N) when N >= 100 -> N;
count_leader_deaths(N) ->
    receive leader_died -> count_leader_deaths(N + 1)
    after 100 -> N
    end.

%% @doc Regression: a caller told it leads a group must own the group's name.
%% A registration fails while any entry for the name exists, including one
%% whose owner died after our lookup; the lookup that follows the lost race
%% then clears that dead entry and finds nobody -- which means the name is
%% free, not that it is ours. Contenders race short-lived owners here and
%% check every leadership they are granted.
find_or_register_leader_owns_name_test_() ->
    {timeout, 60, fun() ->
        start(),
        GroupName = {?MODULE, make_ref()},
        Base =
            #{
                <<"device">> =>
                    test_device(#{ grouper => fun(_, _, _) -> GroupName end })
            },
        Opts = #{ <<"await-inprogress">> => true },
        Deadline = erlang:monotonic_time(millisecond) + 1500,
        Self = self(),
        Churner = spawn(fun() -> churn_owner(GroupName) end),
        Contenders =
            [
                spawn(fun() ->
                    Self ! {unowned, self(), contend(GroupName, Base, Opts, Deadline, 0)}
                end)
            ||
                _ <- lists:seq(1, 4)
            ],
        Unowned =
            lists:sum(
                [ receive {unowned, C, N} -> N after 10000 -> 0 end
                || C <- Contenders ]
            ),
        exit(Churner, kill),
        hb_name:unregister(GroupName),
        ?assertEqual(0, Unowned)
    end}.

churn_owner(GroupName) ->
    Owner = spawn(fun() -> erlang:yield() end),
    hb_name:register(GroupName, Owner),
    churn_owner(GroupName).

contend(GroupName, Base, Opts, Deadline, Unowned) ->
    case erlang:monotonic_time(millisecond) > Deadline of
        true -> Unowned;
        false ->
            Self = self(),
            NewUnowned =
                case find_or_register(Base, #{ <<"path">> => <<"k">> }, Opts) of
                    {leader, GroupName} ->
                        case ets:lookup(hb_name_registry, GroupName) of
                            [{GroupName, Self}] ->
                                ets:delete_object(
                                    hb_name_registry, {GroupName, Self}),
                                Unowned;
                            _ -> Unowned + 1
                        end;
                    _ -> Unowned
                end,
            contend(GroupName, Base, Opts, Deadline, NewUnowned)
    end.

%% @doc Regression: delegating to a new worker forwards only the requests for
%% that worker's group. A worker never matches another group's name, so any
%% other request forwarded to it was stranded in its mailbox.
forward_work_keeps_other_groups_test() ->
    Self = self(),
    Mine = {?MODULE, make_ref()},
    Other = {?MODULE, make_ref()},
    Worker =
        spawn(fun() ->
            receive go -> ok end,
            {messages, Msgs} = erlang:process_info(self(), messages),
            Self ! {worker_mailbox, Msgs}
        end),
    Self ! {resolve, Self, Mine, #{ <<"n">> => 1 }, #{}},
    Self ! {resolve, Self, Other, #{ <<"n">> => 2 }, #{}},
    ok = ?MODULE:forward_work(Worker, Mine, #{}),
    Worker ! go,
    Forwarded = receive {worker_mailbox, M} -> M after 1000 -> timeout end,
    Kept =
        receive {resolve, _, Other, _, _} = K -> K
        after 0 -> missing
        end,
    ?assertEqual([{resolve, Self, Mine, #{ <<"n">> => 1 }, #{}}], Forwarded),
    ?assertMatch({resolve, _, Other, _, _}, Kept).
