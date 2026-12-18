%%% @doc This node's own computation of a process scheduled by a `verified'
%%% foreign scheduler S, and the outbox entries it may therefore admit.
%%%
%%% S's signature counts for nothing. A slot of a followed process P is
%%% usable only when all of these hold:
%%%
%%%   1. `lib_bridge_replica' accepted it: signed by P's scheduler,
%%%      next in slot order, continuing the `base-hashpath' chain, carrying a
%%%      message a real signature vouches for and that is for P. S's URL is
%%%      transport only.
%%%   2. Every confirmed window of S's Arweave schedule archive
%%%      (`dev_scheduler_uploader') that covers the slot agrees with the
%%%      replica, mined `confirmations' deep (default 3; inclusion is the
%%%      first). A format 1 window agrees when it holds that very assignment.
%%%      A format 2 window (`Archive-Format: 2') agrees when its
%%%      `Last-Assignment' tag is the ID of the replica's assignment at its
%%%      `To-Slot': that assignment's `base-hashpath' chain (checked by the
%%%      replica) commits to every slot before it, so the tags alone are read
%%%      and the window's data never is. A window that disagrees is a fork:
%%%      S is frozen and the IDs kept as evidence (S signed both). A slot no
%%%      window of S covers is vouched for by the lowest format 2 window of
%%%      S above it, through the same chain (`beyond/3').
%%%   3. Every input of the slot that claims a process origin passes THIS
%%%      node's door for P (`dev_scheduler_admission:check/3'), as if it had
%%%      been delivered here, and names an outbox entry no earlier slot of P
%%%      took. Whatever S's own door wrote on the assignment is S's word and
%%%      counts for nothing. An input our door refuses stops the follower.
%%%
%%% Each usable slot is computed in the replica's isolated store, with no node
%%% wallet, and its outbox entries are indexed by (P, slot, key) in the
%%% scheduler's store with the provenance the deliverer would stamp
%%% (`lib_process_delivery:origin/3'). The door (`check/5') only reads that
%%% index: it never computes, fetches or waits.
%%%
%%% Following is lazy: a follower starts at the first push from P and keeps
%%% running while the node runs. Its state is cache; losing it costs a
%%% recompute, not safety.
%%%
%%% It polls only as fast as a push is waiting. While a push of P has been
%%% refused 503 for a slot not yet indexed, the replica is brought forward
%%% every `poll-ms' (S's own node, not Arweave). Otherwise it is brought
%%% forward every `idle-poll-ms', to index ahead of the next push. Arweave is
%%% read only when the replica holds slots not yet indexed, at most every
%%% `archive-poll-ms': a window needs `confirmations' blocks of about two
%%% minutes each, so asking more often only spends the gateway's rate limit.
%%% A gateway that refuses (429, 5xx, a transport error, a body that does not
%%% parse) is not asked again before its `Retry-After', nor sooner than a
%%% backoff that doubles per refusal in a row; the next gateway of
%%% `scheduler-follower-gateways' is asked instead. A refusal is never a
%%% crash: the slot waits (fail closed). Windows fetched before a refusal are
%%% kept, so a read of hundreds of windows advances even when the gateway
%%% rate-limits part-way; only windows over slots not indexed yet are fetched.
%%%
%%% A gateway that answers but holds none of the windows wanted (an empty
%%% listing, or a 404 for a listed window's data) is not refused: it is not
%%% backed off, and the next gateway is asked for the rest. Gateways index a
%%% bundle's items at their own pace (arweave.net lagged ardrive.net by over
%%% 30 minutes on 2026-11-17), and any gateway's window is verified the same
%%% way, so a second opinion can only add windows that agree with the replica
%%% or expose a fork. Each window keeps the gateway that answered it (`via').
%%%
%%% The gateways are asked in the order listed, every read: answering once
%%% does not promote a fallback above the first. A gateway that answers but
%%% reports no block for an item (turbo-gateway.com, for every archive item)
%%% confirms nothing, and promoting it once froze every follower on 11-16:
%%% arweave.net 429'd one read and was never asked again.
-module(dev_scheduler_follower).
-device_libraries([lib_gas_chain, lib_gas_ledger, lib_bridge_replica, lib_process_cache, lib_process_delivery,
    lib_arweave_scheduler_blocks]).
-export([check/5, ensure/3]).
-export([archived_ids/1, window_confirmed/4]).
-export([status/1]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(PREFIX, <<"~scheduler@1.0">>).
-define(DEFAULT_POLL_MS, 5000).
-define(DEFAULT_IDLE_POLL_MS, 300000).
-define(DEFAULT_ARCHIVE_POLL_MS, 60000).
-define(MIN_GATEWAY_BACKOFF, 30000).
-define(MAX_GATEWAY_BACKOFF, 600000).
-define(DEFAULT_DEPTH, 3).
-define(DEFAULT_GATEWAY, <<"https://arweave.net">>).
%% Slots judged, then computed by one call, per batch of the index.
-define(INDEX_BATCH, 500).
%% The deliverer's longest backoff (`lib_process_delivery').
-define(MAX_RETRY_AFTER_MS, 600000).
-define(PROGRESS, dev_scheduler_follower_progress).
%% Each follower's state for operators (`status/1'): `{P, Row}'.
-define(STATUS, dev_scheduler_follower_status).
%% How long a deliverer is told to wait before asking a stopped follower again.
-define(STOPPED_RETRY_S, 600).
%% How far past its index a follower's replica verifies: well inside what the
%% cold tier keeps of a process locally (`hot-slots-floor', 2,000 slots).
-define(AHEAD_SLOTS, 1000).
%% How soon a follower whose replica is verifying below its index passes again.
-define(CATCHUP_MS, 1000).
%% A listing of the archive asks only for windows mined at most this many
%% blocks below the highest it holds (about 100 minutes), so a late-indexed
%% item still shows; every `?FULL_LISTING_EVERY'-th listing is whole.
-define(RELIST_BLOCKS, 50).
-define(FULL_LISTING_EVERY, 10).
%% The keys a deliverer sets on a push for the node it posts to, normalised
%% (`computed/1').
-define(SENT_KEYS, [<<"gasforward">>, <<"gasorigin">>, <<"gasoriginkey">>]).

%%% The door ------------------------------------------------------------------

%% @doc `ok' when the delivered `Req' is exactly the entry this node verified
%% for its stamps; throws `{refused, 403 | 503, Why}' otherwise.
check(Signer, Stamps, Req, ProcID, Opts) ->
    % Admission names a scheduler by its committer URI (`uri-did-ar-...');
    % the follower keys, queries and stores by its address.
    S = scheduler_address(Signer),
    #{ <<"admit-process">> := P, <<"admit-slot">> := Slot,
       <<"admit-outbox-key">> := Key, <<"admit-entry">> := EntryID } = Stamps,
    case forked(S, Opts) of
        true -> throw({refused, 403, <<"the sender's scheduler forked its schedule">>});
        false -> ok
    end,
    % An index the operator asked to verify again (`one_unit/1') is not
    % believed while it waits for its follower to reset it: the push waits.
    case reverify_requested(P, Opts) of
        {yes, _} ->
            want(ensure(P, S, Opts), P, hb_util:int(Slot)),
            throw({refused, 503, <<"the sender's index is being verified again">>});
        no -> ok
    end,
    case entry(P, Slot, Key, Opts) of
        not_found ->
            % The follower has verified and indexed the slot, and its outbox
            % holds no such entry: waiting changes nothing. Said, and refused
            % for good (a Loan Wolf hub replay pushed entries its verified
            % outbox never held, and waited 503 unseen for a day).
            indexed(P, Opts) >= hb_util:int(Slot) andalso begin
                ?event(error, {foreign_entry_not_in_verified_outbox,
                    {process, P}, {slot, Slot}, {key, Key}, {scheduler, S}}),
                throw({refused, 403, <<"sender's verified outbox has no such entry">>})
            end,
            % A follower stopped on a refusal of its own never indexes it:
            % the push waits, and says why, until the cause is fixed and the
            % node restarted.
            case stopped_reason(P) of
                undefined -> ok;
                Why ->
                    throw({refused, 503, <<"the sender's follower stopped at ", Why/binary>>,
                        #{ <<"retry-after">> => ?STOPPED_RETRY_S }})
            end,
            % A scheduler that cannot be reached cannot be followed: the push
            % waits (fail closed), and no follower starts with nowhere to read.
            dev_scheduler_admission:location(S, Opts) =:= undefined andalso
                throw({refused, 503, <<"the sender's scheduler cannot be located yet">>}),
            % A push is waiting for this slot: the follower polls fast until
            % it is indexed, and the deliverer is told when to ask again.
            want(ensure(P, S, Opts), P, hb_util:int(Slot)),
            case retry_after(P, hb_util:int(Slot), Opts) of
                undefined -> throw({refused, 503, <<"entry not verified yet">>});
                Secs ->
                    throw({refused, 503, <<"entry not verified yet">>,
                        #{ <<"retry-after">> => Secs }})
            end;
        {ok, #{ <<"entry">> := Entry, <<"origin">> := Origin }} ->
            need(hb_message:id(Entry, all, Opts) =:= EntryID, <<"entry ID does not match">>),
            Expected =
                lib_process_delivery:augment_message(
                    Origin#{
                        <<"from-slot">> => Slot,
                        <<"from-outbox-key">> => Key,
                        <<"from-entry">> => EntryID
                    },
                    Entry,
                    Opts
                ),
            % The body as delivered, against the entry as computed: every key,
            % the stamps included. Both sides have their target's hint
            % stripped, because the deliverer strips it only when it posts to
            % a known location (`lib_process_delivery:sign_entry/7'). An entry
            % the sender evaluated (`resolve') never matches, because its
            % delivered body is the sender node's evaluation, which nobody
            % else can check.
            need(delivered_id(Expected, Opts) =:= delivered_id(Req, Opts),
                <<"message is not the verified entry">>),
            need((catch hb_util:human_id(hb_maps:get(<<"target">>, Entry, none, Opts)))
                    =:= hb_util:human_id(ProcID),
                <<"entry is for another process">>),
            ok
    end.

need(true, _) -> ok;
need(_, Why) -> throw({refused, 403, Why}).

%% Tell the follower a push waits for `Slot', once per higher slot: it keeps
%% only the highest, and every refused retry of a push used to queue another
%% message behind a pass that could run for minutes. The highest slot told is
%% kept per follower, so a new follower for the process is told again.
want(Follower, P, Slot) ->
    ensure_progress_table(),
    Key = {wanted, hb_util:human_id(P)},
    case ets:lookup(?PROGRESS, Key) of
        [{_, Follower, Told}] when Told >= Slot -> ok;
        _ ->
            ets:insert(?PROGRESS, {Key, Follower, Slot}),
            Follower ! {wanted, Slot},
            ok
    end.

%% The address a scheduler URI or address names; a name that is neither is
%% refused, never a crash in the door.
scheduler_address(S) ->
    case hb_committer:address(S) of
        {ok, Address} -> hb_util:human_id(Address);
        error -> throw({refused, 403, <<"the sender's scheduler is not an address">>})
    end.

%% The ID of what the sender computed, as delivered: its commitments, and the
%% keys the delivering node adds while sending (`?SENT_KEYS'), are not part
%% of it, and its target's hint is stripped (`lib_process_delivery').
delivered_id(Msg, Opts) ->
    hb_message:id(
        lib_process_delivery:normalize_message(computed(hb_message:uncommitted(Msg)), Opts),
        none, Opts).

%% A message without the keys its deliverer sets for the node it posts to.
%% The deliverer adds them to a cross-node push, after augmenting it as
%% `check/5' rebuilds it: `gas-forward', the units its chain forwards, and
%% on an answer `gas-origin', the slot it answers (`lib_gas_chain:stamp/4',
%% which also drops any the process wrote). The gas hook takes them only as a
%% signature commits them, and an answer only when this node's own rows show
%% that slot sent its sender a hop: leaving them out of this comparison
%% grants nothing. Every stamped push from a public-scheduled process was
%% refused 403 here, at every node that verifies public (2026-12-08: Loan
%% Wolf v4's Price.Get, WIN and YAP).
computed(Msg) when is_map(Msg) ->
    maps:filter(fun(K, _) -> not lists:member(sent_key(K), ?SENT_KEYS) end, Msg);
computed(Msg) -> Msg.

sent_key(K) when is_binary(K) ->
    binary:replace(binary:replace(hb_util:to_lower(K), <<"-">>, <<>>, [global]),
        <<"_">>, <<>>, [global]);
sent_key(K) -> K.

%%% The follower --------------------------------------------------------------

%% @doc Start following P (scheduled by S) if nothing follows it yet; the
%% follower's PID.
ensure(P, S, Opts) ->
    hb_name:singleton({?MODULE, hb_util:human_id(P)},
        fun() -> follow(P, S, Opts) end).

follow(P, S, Opts) ->
    Cfg = hb_opts:get(<<"scheduler-admission">>, #{}, Opts),
    % A peer's configured location, else the scheduler's own location
    % record: a stranger is followed by re-execution like any verified peer.
    Url = dev_scheduler_admission:location(S, Opts),
    Dir = hb_util:bin(hb_maps:get(<<"replica-dir">>, Cfg, replica_dir(Opts), Opts)),
    Ms = fun(Key, Default) -> hb_util:int(hb_maps:get(Key, Cfg, Default, Opts)) end,
    Indexed = indexed(P, Opts),
    F0 = #{ p => hb_util:human_id(P), s => S, url => Url, dir => Dir, opts => Opts,
        poll => Ms(<<"poll-ms">>, ?DEFAULT_POLL_MS),
        idle_poll => Ms(<<"idle-poll-ms">>, ?DEFAULT_IDLE_POLL_MS),
        archive_poll => Ms(<<"archive-poll-ms">>, ?DEFAULT_ARCHIVE_POLL_MS),
        depth => Ms(<<"confirmations">>, ?DEFAULT_DEPTH),
        gateways => gateways(Opts), archive_at => now_ms(),
        indexed => Indexed, wanted => Indexed, windows => [],
        progress => {now_ms(), Indexed, undefined} },
    % Seen from the moment it starts, not after its first pass: a first pass
    % can verify and index for an hour (RNG, 2026-12-13).
    publish_status(F0#{ starting => true }),
    loop(F0).

%% @doc Where replicas live by default: `admission-replica' beside the
%% node's first LMDB store, on the store volume. Relative to the working
%% directory it sat in the container's writable layer: 32 GB on paralith,
%% recomputed from slot 0 on every container recreate (audit 2026-11-21).
replica_dir(Opts) ->
    Stores =
        hb_store:normalize_stores(
            case hb_opts:get(<<"store">>, [], Opts) of
                M when is_map(M) -> [M];
                L when is_list(L) -> L;
                _ -> []
            end),
    case [ N || #{ <<"store-module">> := hb_store_lmdb, <<"name">> := N } <- Stores ] of
        [Name | _] -> filename:join(filename:dirname(hb_util:bin(Name)), <<"admission-replica">>);
        [] -> <<"admission-replica">>
    end.

%% @doc The gateways the follower reads Arweave from, in order of preference:
%% `scheduler-follower-gateways', else `scheduler-upload-gateway', else
%% arweave.net. Each carries when it may next be asked and its backoff.
gateways(Opts) ->
    Listed =
        dev_scheduler_uploader:list_option(
            hb_opts:get(<<"scheduler-follower-gateways">>, [], Opts), Opts),
    URLs =
        case Listed of
            [] -> [hb_util:bin(hb_opts:get(<<"scheduler-upload-gateway">>,
                    ?DEFAULT_GATEWAY, Opts))];
            _ -> Listed
        end,
    [ #{ url => URL, not_before => now_ms(), backoff => 0 } || URL <- URLs ].

loop(F) ->
    F2 = attempt(F),
    publish_status(F2),
    want_dependency(F2),
    case maps:get(stopped, F2, false) of
        true -> stopped(F2);
        false -> wait(F2#{ next_at => now_ms() + interval(maps:get(indexed, F), F2) })
    end.

%% One pass, or the follower as it was with the pass's error and since when.
attempt(F) ->
        try maps:without([last_error, failing_since], pass(F))
        catch Class:Reason:Stack ->
            ?event(warning, {foreign_follower_pass_failed,
                {p, maps:get(p, F)}, {class, Class}, {reason, Reason}, {trace, Stack}}),
            % A pass that fails every time neither stops nor waits: say so,
            % with when it started failing (Paralith, 2026-12-13: 99 failed
            % passes no operator could see).
            F#{ last_error => pass_error(Class, Reason, Stack),
                failing_since => maps:get(failing_since, F, erlang:system_time(millisecond)) }
        end.

%% A follower stopped on a refusal of its own keeps its name and its reason:
%% the refusal is deterministic, so following again from the same index only
%% stops again (RNG and Paralith, 2026-12-13: hundreds of stops a day, each
%% restart the next push of the same stuck process). The door answers every
%% push of the process with the reason (`check/5'); a node restart, after the
%% cause is fixed, follows it again.
stopped(F) ->
    receive _ -> stopped(F) end.

%% Sleep until the next pass. A push refused for a slot not yet indexed
%% brings it forward to `poll-ms' from now, if it was further off; so does
%% the other process's slot an input is halted on being indexed.
wait(F = #{ next_at := At }) ->
    Step = case waits_on(F) of
        none -> At - now_ms();
        _ -> min(At - now_ms(), ?CATCHUP_MS)
    end,
    receive
        {wanted, Slot} -> wait(wanted(F, Slot, now_ms()))
    after max(0, Step) ->
        case now_ms() >= At orelse dependency_indexed(F) of
            true -> loop(F);
            false -> wait(F)
        end
    end.

%% A follower halted on an input from another process waits on that
%% process's slot, and that slot is wanted from the other process's follower
%% exactly as a push's slot is: nothing else asks for it, so a dependency
%% with no push of its own advanced only at `idle-poll-ms'. The waiter then
%% runs as soon as the slot is indexed, not at its own `poll-ms'. A chain of
%% them (Loan Wolf payouts behind VBK2 behind the YAP token behind a YAP DAO,
%% on RNG, 2026-12-18) moved one idle poll per hop.
want_dependency(F) ->
    case waits_on(F) of
        none -> ok;
        {D, M} ->
            case hb_name:lookup({?MODULE, D}) of
                Pid when is_pid(Pid), Pid =/= self() -> want(Pid, D, M);
                _ -> ok
            end
    end.

%% `{Process, Slot}' that the input this follower is halted on came from, or `none'.
waits_on(#{ waiting := #{ <<"on">> := <<"input">>, <<"process">> := D,
        <<"process-slot">> := M } }) when is_binary(D), M =/= null ->
    try {hb_util:human_id(D), hb_util:int(M)} catch _:_ -> none end;
waits_on(_) -> none.

%% Whether the dependency's follower has indexed the slot waited on.
dependency_indexed(F) ->
    case waits_on(F) of
        none -> false;
        {D, M} ->
            try ets:lookup(?STATUS, D) of
                [{_, #{ <<"indexed">> := I }}] when is_integer(I) -> I >= M;
                _ -> false
            catch error:badarg -> false
            end
    end.

wanted(F = #{ wanted := Wanted, next_at := At, poll := Poll }, Slot, Now) ->
    F#{ wanted := max(Wanted, Slot), next_at := min(At, Now + Poll) }.

%% Fast while a push waits for a slot not yet indexed; slow otherwise.
%% A follower that is catching up goes on at once: a replica still verifying
%% below the index (after a re-verify, `reverify/3'), or a pass that indexed
%% further (from `Before') and still owes a wanted slot. Waiting `poll-ms'
%% between slices (ten minutes on Paralith) made a 188,000-slot catch-up take
%% six hours, and a wanted slot 185,000 past a re-verified index (VBK2,
%% 2026-12-18) most of a day. `poll-ms' paces only a pass that made no
%% progress, which is waiting on something else.
interval(_Before, #{ verified := Verified, indexed := Indexed })
        when Verified < Indexed -> ?CATCHUP_MS;
interval(Before, #{ wanted := Wanted, indexed := Indexed })
        when Wanted > Indexed, Indexed > Before -> ?CATCHUP_MS;
interval(_Before, #{ wanted := Wanted, indexed := Indexed, poll := Poll })
        when Wanted > Indexed -> Poll;
interval(_Before, #{ idle_poll := Idle }) -> Idle.

%% Monotonic, and possibly negative: every deadline starts at `now_ms()', never 0.
now_ms() -> erlang:monotonic_time(millisecond).

%%% Status --------------------------------------------------------------------

%% @doc Every follower this node runs, for operators (`/~scheduler@1.0/followers'):
%% the process and the scheduler it is verified under, the slot indexed, the
%% slot its replica verified, the highest slot a push waits for, the indexing
%% rate, what it waits on (an archive window over a slot, or another process's
%% slot an input of it came from), and why it stopped, if it did.
status(_Opts) ->
    Rows = try ets:tab2list(?STATUS) catch error:badarg -> [] end,
    [Row || {_, Row} <- lists:keysort(1, Rows)].

publish_status(F = #{ p := P }) ->
    ensure_progress_table(),
    Rate = case maps:get(progress, F, undefined) of {_, _, R} when is_number(R) -> R; _ -> null end,
    Row = #{
        <<"process">> => P,
        <<"scheduler">> => hb_util:bin(maps:get(s, F)),
        <<"indexed">> => maps:get(indexed, F, -1),
        <<"verified">> => maps:get(verified, F, -1),
        <<"wanted">> => maps:get(wanted, F, -1),
        <<"rate">> => Rate,
        <<"state">> =>
            case {maps:get(stopped, F, false), maps:get(starting, F, false)} of
                {true, _} -> <<"stopped">>;
                {false, true} -> <<"starting">>;
                {false, false} -> <<"running">>
            end,
        <<"reset">> => maps:get(reset, F, null),
        <<"waiting">> => case maps:get(waiting, F, none) of none -> null; W -> W end,
        <<"stopped">> => maps:get(stop, F, null),
        <<"last-error">> => maps:get(last_error, F, null),
        <<"failing-since">> => maps:get(failing_since, F, null),
        <<"updated">> => erlang:system_time(millisecond)
    },
    ets:insert(?STATUS, {P, Row}),
    ok.

%% A failed pass as operators read it: class, reason and the top frame.
pass_error(Class, Reason, Stack) ->
    Frame =
        case Stack of
            [{M, Fn, A, Loc} | _] ->
                iolist_to_binary(io_lib:format("~p:~p/~p ~s:~p", [M, Fn,
                    case A of N when is_integer(N) -> N; L when is_list(L) -> length(L) end,
                    proplists:get_value(file, Loc, "?"), proplists:get_value(line, Loc, 0)]));
            _ -> null
        end,
    Text = iolist_to_binary(io_lib:format("~0p", [Reason])),
    #{ <<"class">> => hb_util:bin(Class),
       <<"reason">> => binary:part(Text, 0, min(byte_size(Text), 300)),
       <<"at">> => Frame }.

%% Why the follower of `P' stopped, or `undefined' while it runs.
stopped_reason(P) ->
    try ets:lookup(?STATUS, hb_util:human_id(P)) of
        [{_, #{ <<"state">> := <<"stopped">>, <<"stopped">> := #{ <<"slot">> := N, <<"reason">> := Why } }}] ->
            <<"slot ", (hb_util:bin(N))/binary, ": ", Why/binary>>;
        _ -> undefined
    catch error:badarg -> undefined
    end.

%% What an input that is not admissible yet waits on: the process it came
%% from and that process's slot (`admit-process', `admit-slot'), when it says.
dependency(N, A, ROpts) ->
    Body = try hb_cache:ensure_all_loaded(hb_maps:get(<<"body">>, A, #{}, ROpts), ROpts) catch _:_ -> #{} end,
    Get = fun(K) -> try hb_maps:get(K, Body, hb_maps:get(K, A, null, ROpts), ROpts) catch _:_ -> null end end,
    #{ <<"slot">> => N, <<"on">> => <<"input">>,
       <<"process">> => Get(<<"admit-process">>), <<"process-slot">> => Get(<<"admit-slot">>) }.

%%% Progress ------------------------------------------------------------------

%% @doc When, in whole seconds, a push of slot `Slot' of P is worth posting
%% again: the follower's estimate of when it indexes the slot, from its
%% measured rate, between `poll-ms' and ten minutes (the deliverer's longest
%% backoff). `undefined' when there is no estimate: the follower has indexed
%% nothing since it started, or has already indexed the slot (the entry is
%% not in its outbox, and waiting will not change that). A deliverer told
%% nothing backs off from 1 s to 10 min, so a push whose slot was indexed
%% just after its 10-minute backoff began waited 10 minutes for nothing.
retry_after(P, Slot, Opts) ->
    Poll = hb_util:int(hb_maps:get(<<"poll-ms">>,
        hb_opts:get(<<"scheduler-admission">>, #{}, Opts), ?DEFAULT_POLL_MS, Opts)),
    case progress_of(hb_util:human_id(P)) of
        {Indexed, Rate} when Slot > Indexed, Rate > 0 ->
            Ms = min(?MAX_RETRY_AFTER_MS, max(Poll, round((Slot - Indexed) * 1000 / Rate))),
            (Ms + 999) div 1000;
        _ -> undefined
    end.

%% Record the follower's indexed slot and its rate in slots per second,
%% smoothed over batches.
progress(F = #{ p := P, indexed := Indexed }) ->
    Now = now_ms(),
    Rate =
        case maps:get(progress, F, undefined) of
            {At, From, Old} when Now > At ->
                New = (Indexed - From) * 1000 / (Now - At),
                case Old of
                    undefined -> New;
                    _ -> 0.5 * Old + 0.5 * New
                end;
            {_, _, Old} -> Old;
            undefined -> undefined
        end,
    ensure_progress_table(),
    case Rate of
        undefined -> ok;
        _ -> ets:insert(?PROGRESS, {P, Indexed, Rate})
    end,
    F#{ progress => {Now, Indexed, Rate} }.

progress_of(P) ->
    try ets:lookup(?PROGRESS, P) of
        [{_, Indexed, Rate}] -> {Indexed, Rate};
        [] -> undefined
    catch error:badarg -> undefined
    end.

%% Owned by a process that never exits: a table dies with its owner.
ensure_progress_table() ->
    lists:foreach(fun ensure_table/1, [?PROGRESS, ?STATUS]).

ensure_table(Name) ->
    case ets:whereis(Name) of
        undefined ->
            Parent = self(),
            Ref = make_ref(),
            spawn(fun() ->
                try ets:new(Name, [named_table, public, set]) of
                    _ -> Parent ! {Ref, ok}, receive after infinity -> ok end
                catch error:badarg -> Parent ! {Ref, ok}
                end
            end),
            receive {Ref, ok} -> ok after 5000 -> ok end;
        _ -> ok
    end.

%% One pass: bring the replica forward, then index every slot that is
%% verified, archived deep enough and whose inputs we re-admit.
pass(F0) ->
    F = #{ p := P, url := Url, dir := Dir, opts := Opts, indexed := Indexed } = one_unit(F0),
    % A snapshot from the cold tier is past the index, and the index needs
    % every slot after its own: computing below a snapshot is what crashed
    % every pass of a follower whose index was fresh (`one_unit/1').
    R0 = lib_bridge_replica:load(P, Url, Opts#{ <<"replica-restore">> => false }, Dir, keep),
    % Verify further only while the replica is not far ahead of the index:
    % what it verified and the follower has not indexed must still be held
    % locally when the follower comes to it, and the cold tier keeps only
    % each process's newest slots (WIN, 2026-12-10: a follower stopped for
    % three days at 188,593 while its replica verified on to 208,123, and
    % the slots it needed next were pruned).
    R =
        case maps:get(slot, R0, -1) < verify_to(Indexed, maps:get(windows, F, [])) of
            true -> lib_bridge_replica:forward(R0);
            false -> R0
        end,
    pass_indexed(F#{ verified => maps:get(slot, R, -1) }, R, Indexed).

%% The slot the replica may verify to: `?AHEAD_SLOTS' past the index, and on
%% to the last slot of the window that vouches for the next slot to index when
%% no window covers it (`beyond/3'). That window agrees only once the replica
%% holds its last slot, so a cap below it waited for ever (yApFM on RNG,
%% 2026-12-17: indexed 236, no window over 237..11,621, the vouching window
%% 11,622..13,312, the replica held at 7,543; YAP, an RNG market and Loan
%% Wolf's payouts waited behind it for days).
verify_to(Indexed, Windows) ->
    N = Indexed + 1,
    Ahead = Indexed + ?AHEAD_SLOTS,
    case [ W || W = #{ from := From, to := To } <- Windows, From =< N, N =< To ] of
        [] ->
            case lists:keysort(1, [ {From, To} || #{ from := From, to := To, last := _ } <- Windows, From > N ]) of
                [{_, To} | _] -> max(Ahead, To);
                [] -> Ahead
            end;
        _ -> Ahead
    end.

pass_indexed(F, R, Indexed) ->
    case R of
        #{ slot := Top } when Top > Indexed ->
            F2 = prune(index(Indexed + 1, Top, R, with_windows(F, now_ms()))),
            % Every slot computed is indexed: keep only the head and the
            % newest snapshots of the replica's computed states.
            ok = lib_bridge_replica:prune(R),
            F2;
        _ -> F
    end.

%% Index `From'..`Top', `?INDEX_BATCH' slots at a time. Each batch is judged
%% slot by slot first (archived, re-admitted); the slots that pass are then
%% computed by ONE call for the last of them, which computes and stores every
%% slot before it on the way, and their entries are written in one write.
%% Computing slot by slot replayed from the last VM snapshot on every call
%% (`lib_bridge_replica:execution_opts/2'). A slot that does not pass ends
%% the batch after the slots before it are indexed.
index(From, Top, _R, F) when From > Top -> F;
index(From, Top, R, F) ->
    Last = min(Top, From + ?INDEX_BATCH - 1),
    {Ready, Halt0} = judge(lists:seq(From, Last), R, F, []),
    {F2, Halt} =
        case index_batch(lists:reverse(Ready), R, F) of
            {ok, Indexed} -> {Indexed, Halt0};
            {not_yet, CannotCompute} -> {F, {not_yet, CannotCompute}}
        end,
    publish_status(F2),
    case Halt of
        none -> index(Last + 1, Top, R, F2#{ waiting => none });
        not_yet -> F2;
        {not_yet, Waiting} -> F2#{ waiting => Waiting };
        {fork, N, Archived, A} -> freeze(F2, N, Archived, A);
        {refused, N, Why} -> stop(F2, N, Why);
        {gone, N} -> reverify(F2, R, N)
    end.

%% A slot the follower must index is no longer held by its replica (shipped
%% to the cold tier and pruned locally, and not readable back): verify the
%% sender's schedule again, from the scheduler that serves it, as on first
%% follow, and index it again with it (`reset_unit/3'). Every pass failed on
%% that slot for ever otherwise, and every push of the sender waited 503
%% (WIN, YAP and a PUSD lane on Paralith, 2026-12-10).
reverify(F, _R, N) ->
    reset_unit(F, <<"slot ", (integer_to_binary(N))/binary, " is no longer held">>, none).

%%% One unit ------------------------------------------------------------------
%%%
%%% A follower's index and its replica are one unit: the index holds what the
%%% replica computed, so they are reset together or not at all. A unit has an
%%% id, written beside each (the index's under `admission-unit', the
%%% replica's in `<dir>/<P>.unit'); the index's rows live under it. A pass
%%% that finds the two ids differ, or one side with state and the other
%%% without, resets both: a fresh index beside an old replica crashed every
%%% pass for 50 minutes (169 times) computing below the replica's pruned
%%% states, and an old index beside a replica verified again stayed believed.
%%% An index and a replica from before units, both with state or both
%%% without, are one unit as they stand (`legacy': the rows where they are).
%%%
%%% An operator resets a process's unit with `scheduler-follower-reverify':
%%% `<pid>:<tag>' resets it once for each new tag (after a change to what a
%%% replica computes, such as a read of another process as of the slot,
%%% `lib_process_asof').

one_unit(F = #{ p := P, dir := Dir, opts := Opts }) ->
    case reverify_requested(P, Opts) of
        {yes, Tag} -> reset_unit(F, <<"the operator asked (", Tag/binary, ")">>, Tag);
        no ->
            case {unit(P, Opts), replica_unit(Dir, P)} of
                {U, U} when is_binary(U) -> F;
                {none, none} ->
                    case (indexed(P, Opts) >= 0) =:= replica_exists(Dir, P) of
                        true -> adopt_unit(F, <<"legacy">>);
                        false -> reset_unit(F, <<"the index and the replica disagree">>, none)
                    end;
                _ -> reset_unit(F, <<"the index and the replica are of different units">>, none)
            end
    end.

adopt_unit(F = #{ p := P, dir := Dir, opts := Opts }, U) ->
    ok = hb_store:write(store(Opts), #{ unit_path(P) => U }, Opts),
    ok = hb_store:flush(store(Opts), Opts),
    ok = write_replica_unit(Dir, P, U),
    F.

%% Reset the index and the replica of P together: in an order where a crash
%% at any point leaves them different, so the next pass resets both again.
reset_unit(F = #{ p := P, dir := Dir, opts := Opts }, Why, Tag) ->
    ?event(warning, {foreign_follower_resets, {process, P}, {why, Why},
        {indexed, maps:get(indexed, F, -1)}}),
    _ = file:delete(replica_unit_file(Dir, P)),
    Base = <<Dir/binary, "/", P/binary>>,
    Stores = [ lib_bridge_replica:lmdb(Name) || Name <- [Base, <<Base/binary, ".computed">>] ],
    ok = hb_store:start(Stores),
    ok = hb_store:reset(Stores),
    _ = file:delete(<<Base/binary, ".cursor.json">>),
    U = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Rows = #{ unit_path(P) => U },
    ok = hb_store:write(store(Opts),
        case Tag of none -> Rows; _ -> Rows#{ reverified_path(P) => Tag } end, Opts),
    ok = hb_store:flush(store(Opts), Opts),
    ok = write_replica_unit(Dir, P, U),
    ensure_progress_table(),
    ets:delete(?PROGRESS, P),
    F#{ indexed => -1, verified => -1, waiting => none, windows => [],
        progress => {now_ms(), -1, undefined},
        reset => #{ <<"reason">> => Why, <<"at">> => erlang:system_time(millisecond) } }.

reverify_requested(P, Opts) ->
    Listed = hb_opts:get(<<"scheduler-follower-reverify">>, [], Opts),
    Entries = case Listed of L when is_list(L) -> L; B when is_binary(B) ->
        binary:split(B, <<",">>, [global, trim_all]); _ -> [] end,
    Tags = [ case binary:split(string:trim(hb_util:bin(E)), <<":">>) of
                 [Pid, Tag] -> {Pid, Tag};
                 [Pid] -> {Pid, <<"1">>}
             end || E <- Entries ],
    case lists:keyfind(hb_util:human_id(P), 1, Tags) of
        {_, Tag} ->
            case read_marker(reverified_path(P), Opts) of
                {ok, Tag} -> no;
                _ -> {yes, Tag}
            end;
        false -> no
    end.

unit(P, Opts) ->
    case read_marker(unit_path(P), Opts) of
        {ok, U} -> U;
        not_found -> none
    end.

read_marker(Path, Opts) ->
    case hb_store:read(store(Opts), #{ <<"read">> => Path, <<"exact">> => true }, Opts) of
        {ok, Bin} -> {ok, Bin};
        _ -> not_found
    end.

%% The namespace of P's index rows: its unit's.
ns(P, Opts) ->
    case unit(P, Opts) of
        U when U =:= none; U =:= <<"legacy">> -> hb_util:human_id(P);
        U -> <<(hb_util:human_id(P))/binary, ".", U/binary>>
    end.

replica_unit_file(Dir, P) -> <<Dir/binary, "/", (hb_util:human_id(P))/binary, ".unit">>.

replica_unit(Dir, P) ->
    case file:read_file(replica_unit_file(Dir, P)) of
        {ok, U} -> U;
        _ -> none
    end.

replica_exists(Dir, P) ->
    filelib:is_regular(<<Dir/binary, "/", (hb_util:human_id(P))/binary, ".cursor.json">>).

write_replica_unit(Dir, P, U) ->
    File = replica_unit_file(Dir, P),
    ok = filelib:ensure_dir(binary_to_list(File)),
    Tmp = <<File/binary, ".tmp">>,
    ok = file:write_file(Tmp, U),
    file:rename(Tmp, File).

%% `{Ready, Halt}': the slots from the first of `Slots' on that may be
%% indexed, newest first, each with the entries its input took, and why the
%% run stopped (`none' when every slot passed).
judge([], _R, _F, Ready) -> {Ready, none};
judge([N | Rest], R = #{ opts := ROpts, slot := Top }, F = #{ p := P, opts := Opts }, Ready) ->
    try judge_slot(N, Rest, R, F, Ready, Top, P, ROpts, Opts)
    catch throw:{gone, S} -> {Ready, {gone, S}}
    end.

judge_slot(N, Rest, R, F, Ready, Top, P, ROpts, Opts) ->
    A = replica_assignment(P, N, ROpts),
    IdAt =
        fun(S) when S =:= N -> hb_message:id(A, signed, ROpts);
           (S) when S > Top -> not_held;
           (S) -> hb_message:id(replica_assignment(P, S, ROpts), signed, ROpts)
        end,
    case archived(N, IdAt, F) of
        not_yet -> {Ready, {not_yet, #{ <<"slot">> => N, <<"on">> => <<"archive-window">> }}};
        {fork, Archived} -> {Ready, {fork, N, Archived, A}};
        ok ->
            TakenHere = lists:append([ T || {_, T} <- Ready ]),
            case readmit(A, P, ROpts, Opts, TakenHere) of
                not_yet -> {Ready, {not_yet, dependency(N, A, ROpts)}};
                {refused, Why} -> {Ready, {refused, N, Why}};
                {ok, Taken} -> judge(Rest, R, F, [{N, Taken} | Ready])
            end
    end.

%% A verified slot of the replica; `{gone, N}' is thrown when the replica no
%% longer holds it (`reverify/3').
replica_assignment(P, N, ROpts) ->
    case hb_cache:read(lib_bridge_replica:slot_path(P, N, none), ROpts) of
        {ok, A} -> hb_cache:ensure_all_loaded(A, ROpts);
        _ -> throw({gone, N})
    end.

%% `{ok, F}' with the batch indexed, or `{not_yet, Waiting}' when its last
%% slot cannot be computed yet: nothing of it is indexed, and the follower
%% says what it waits on (a read of another process it cannot know yet,
%% `lib_process_asof', or why the computation failed) and tries again.
index_batch([], _R, F) -> {ok, F};
index_batch(Ready, #{ proc := Proc, opts := ROpts }, F = #{ p := P, opts := Opts }) ->
    {Last, _} = lists:last(Ready),
    % Behind the live slots: a follower's replica computes another node's
    % process for its own index, at low priority (`lib_bridge_replica').
    Prev = process_flag(priority, low),
    Computed =
        try hb_ao:resolve(Proc, #{ <<"path">> => <<"compute">>, <<"slot">> => Last }, ROpts)
        catch Class:Reason -> {error, {Class, Reason}}
        after process_flag(priority, Prev)
        end,
    case Computed of
        {ok, _} ->
            ok = write_entries(P, Ready, Proc, ROpts, Opts),
            {ok, progress(F#{ indexed := Last })};
        Other ->
            ?event(warning, {foreign_follower_cannot_compute, {process, P}, {slot, Last},
                {result, Other}}),
            {not_yet, #{ <<"slot">> => Last, <<"on">> => <<"compute">>,
                <<"reason">> => compute_reason(Other) }}
    end.

compute_reason({error, #{ <<"not-yet">> := true, <<"body">> := Why }}) -> Why;
compute_reason({error, Err}) when is_map(Err) ->
    short(hb_maps:get(<<"body">>, Err, Err, #{}));
compute_reason(Other) -> short(Other).

short(B) when is_binary(B) -> binary:part(B, 0, min(byte_size(B), 300));
short(T) -> short(iolist_to_binary(io_lib:format("~0p", [T]))).

%% Windows wholly at or below the indexed slot can no longer hold back or
%% fork a slot to index: `archived/3' scans the rest for every slot.
prune(F = #{ windows := Windows, indexed := Indexed }) ->
    F#{ windows := [ W || W = #{ to := To } <- Windows, To > Indexed ] }.

%% The slot's input as an input of P at THIS node's door: `{ok, Taken}' with
%% the outbox entry it names (`[]' for one that claims no origin), `not_yet'
%% while the door would answer 503, `{refused, Why}' otherwise. `TakenHere'
%% are the entries earlier slots of the same batch took, not written yet.
readmit(A, P, ROpts, Opts) -> readmit(A, P, ROpts, Opts, []).
readmit(A, P, ROpts, Opts, TakenHere) ->
    Body = hb_cache:ensure_all_loaded(hb_maps:get(<<"body">>, A, #{}, ROpts), ROpts),
    try dev_scheduler_admission:check(P, Body, Opts) of
        none ->
            % S may not admit what our door would not: its `admit-*' would be
            % believed when we recompute P.
            case hb_maps:get(<<"admit-process">>, A, not_found, ROpts) of
                not_found -> {ok, []};
                _ -> {refused, <<"S admitted an input our door does not">>}
            end;
        {Stamps, _Policy, _Epoch} ->
            Taken = dev_scheduler_admission:ids(Stamps, Opts),
            case [ ID || ID <- Taken, lists:member(ID, TakenHere) orelse taken(P, ID, Opts) ] of
                [] -> {ok, Taken};
                _ -> {refused, <<"an outbox entry is an input of the process twice">>}
            end
    catch
        throw:{refused, 503, _} -> not_yet;
        throw:{refused, 503, _, _} -> not_yet;
        throw:{refused, _, Why} -> {refused, Why}
    end.

%%% The archive ---------------------------------------------------------------

%% `ok' when every confirmed archive window over slot N agrees with the
%% replica (`IdAt(Slot)': the replica's assignment ID at a slot it holds,
%% else `not_held'; a bare ID is slot N's); `{fork, Archived}' when any
%% disagrees; `not_yet' when no window vouches for N yet (`beyond/3'), or a
%% format 2 window over N ends at a slot the replica does not hold yet.
archived(N, AssignmentID, F) when is_binary(AssignmentID) ->
    archived(N, fun(S) when S =:= N -> AssignmentID; (_) -> not_held end, F);
archived(N, IdAt, #{ windows := Windows }) ->
    case [ W || W = #{ from := From, to := To } <- Windows, From =< N, N =< To ] of
        [] -> beyond(N, IdAt, Windows);
        Ws ->
            Verdicts = [ agrees(W, N, IdAt) || W <- Ws ],
            case lists:member(false, Verdicts) of
                true -> {fork, [ maps:get(id, W) || W <- Ws ]};
                false ->
                    case lists:member(not_held, Verdicts) of
                        true -> not_yet;
                        false -> ok
                    end
            end
    end.

%% A slot no window of S covers: S archived its range under a key it does not
%% schedule with (public's node key, YAP and WIN on 2026-11-29), or no
%% gateway lists the window. The lowest format 2 window of S above it commits
%% to it all the same, through its last assignment's chain.
beyond(N, IdAt, Windows) ->
    case lists:keysort(1, [ {From, W} || W = #{ from := From, last := _ } <- Windows, From > N ]) of
        [] -> not_yet;
        [{_, W} | _] ->
            case agrees(W, N, IdAt) of
                true -> ok;
                not_held -> not_yet;
                false -> {fork, [maps:get(id, W)]}
            end
    end.

%% Format 2: the window's last assignment, which commits to the slots before
%% it. Format 1: slot N's own assignment, among those the window holds.
agrees(#{ last := Last, to := To }, _N, IdAt) ->
    case IdAt(To) of
        not_held -> not_held;
        ID -> ID =:= Last
    end;
agrees(#{ ids := IDs }, N, IdAt) -> lists:member(IdAt(N), IDs).

%% The archive windows of P that S signed and that are mined deep enough, read
%% from the first gateway that may be asked and answers with a window wanted,
%% once `archive-poll-ms' has passed since the last read. Every window fetched
%% is kept, also from a gateway that refused or came up short part-way.
with_windows(F = #{ archive_at := At }, Now) when Now < At -> F;
with_windows(F = #{ gateways := Gateways, archive_poll := Every }, Now) ->
    case read_archive(Gateways, Now, F, []) of
        {ok, F2, Gateways2} ->
            (listed(F2))#{ gateways := Gateways2, archive_at := Now + Every };
        {none, F2, Gateways2} ->
            % Every gateway is cooling down: ask again when the first may be.
            Next = lists:min([ NB || #{ not_before := NB } <- Gateways2 ]),
            (listed(F2))#{ gateways := Gateways2, archive_at := max(Next, Now + 1000) }
    end.

%% Count a read, and keep the highest block any window held was mined in.
listed(F = #{ windows := Windows }) ->
    Heights = [ H || #{ height := H } <- Windows, is_integer(H) ],
    F#{ listings => maps:get(listings, F, 0) + 1,
        top_height => lists:max([maps:get(top_height, F, -1) | Heights]) }.

%% The lowest block a listing asks for windows from: none on the first read
%% and every `?FULL_LISTING_EVERY'-th, else `?RELIST_BLOCKS' below the
%% highest block a held window was mined in. A whole listing is 100 windows a
%% request: 124 requests a read for one process of 10,000 slots archived a
%% few slots a window, every `archive-poll-ms' (2026-11-16), which is what
%% the gateway rate-limited.
floor_height(F = #{ top_height := Top }) when is_integer(Top), Top >= 0 ->
    case maps:get(listings, F, 0) rem ?FULL_LISTING_EVERY of
        0 -> undefined;
        _ -> max(0, Top - ?RELIST_BLOCKS)
    end;
floor_height(_) -> undefined.

%% Try each gateway in the order listed, skipping one not to be asked yet; a
%% gateway that fails is backed off and the next one tried, starting from the
%% windows the failed one did fetch. A gateway that answers without every
%% window wanted (none listed, or a listed one's data 404) hands the rest to
%% the next, unpunished. The order never changes.
read_archive(Gateways, Now, F, Tried) -> read_archive(Gateways, Now, F, Tried, none).
read_archive([], _Now, F, Tried, Answered) -> {Answered, F, lists:reverse(Tried)};
read_archive([G = #{ not_before := NB } | Rest], Now, F, Tried, Answered) when NB > Now ->
    read_archive(Rest, Now, F, [G | Tried], Answered);
read_archive([G = #{ url := URL } | Rest], Now, F = #{ p := P, windows := Have }, Tried, Answered) ->
    case new_windows(hb_util:list(URL), F) of
        {ok, New, complete} when New =/= [] ->
            {ok, F#{ windows := Have ++ New },
                lists:reverse(Tried) ++ [G#{ backoff := 0 } | Rest]};
        {ok, New, _} ->
            ?event(scheduler_follower, {foreign_follower_gateway_short,
                {p, P}, {gateway, URL}, {windows, length(New)}}),
            read_archive(Rest, Now, F#{ windows := Have ++ New },
                [G#{ backoff := 0 } | Tried], ok);
        {refused, New, Class, Reason} ->
            G2 = back_off(G, retry_after(Reason), Now),
            ?event(warning, {foreign_follower_gateway_refused,
                {p, P}, {gateway, URL}, {reason, refusal(Class, Reason)},
                {windows_kept, length(New)},
                {retry_in_ms, maps:get(not_before, G2) - Now}}),
            read_archive(Rest, Now, F#{ windows := Have ++ New }, [G2 | Tried], Answered)
    end.

%% Not before the gateway's `Retry-After', nor sooner than double the last
%% backoff (at least `?MIN_GATEWAY_BACKOFF', at most `?MAX_GATEWAY_BACKOFF').
back_off(G = #{ backoff := Last }, RetryAfter, Now) ->
    Doubled = min(?MAX_GATEWAY_BACKOFF, max(?MIN_GATEWAY_BACKOFF, 2 * Last)),
    G#{ backoff := Doubled, not_before := Now + max(Doubled, RetryAfter) }.

retry_after({gateway_status, _Status, RetryAfter}) -> RetryAfter;
retry_after(_) -> 0.

refusal(_, {gateway_status, Status, _}) -> {status, Status};
refusal(Class, Reason) -> {Class, Reason}.

%% `{ok, Windows, complete | missing}' (`missing' when a listed window's data
%% was not found here), or `{refused, Fetched, Class, Reason}' with the
%% windows fetched before the gateway refused.
new_windows(Gateway, F) ->
    try wanted_windows(Gateway, F) of
        Wanted -> fetch_windows(Gateway, Wanted, [], complete)
    catch Class:Reason -> {refused, [], Class, Reason}
    end.

%% The confirmed windows not held yet that reach past the indexed slot, once
%% each (arweave.net lists every archive item twice, once with its block and
%% once without), lowest slots first: those are what indexing waits on.
wanted_windows(Gateway, F = #{ p := P, s := S, depth := Depth, windows := Have,
        indexed := Indexed }) ->
    Height = binary_to_integer(string:trim(gateway(get, Gateway, "/height", none, 15000))),
    Edges = archive_edges(Gateway, S, P, floor_height(F), #{}),
    Known = [ maps:get(id, W) || W <- Have ],
    lists:keysort(2, lists:ukeysort(1,
        [ {ID, hb_util:int(tag(<<"From-Slot">>, Tags)), To, maps:get(<<"height">>, Block), Tags}
        || #{ <<"node">> := #{ <<"id">> := ID, <<"tags">> := Tags,
                <<"block">> := Block } } <- Edges,
           not lists:member(ID, Known),
           window_confirmed(Block, Height, Depth, true),
           To <- [hb_util:int(tag(<<"To-Slot">>, Tags))],
           To > Indexed ])).

%% A format 2 window is its tags; a format 1 window is read whole, for the
%% assignment IDs it holds. A format this build does not know fails closed:
%% it is never a window, so the slots it covers wait.
fetch_windows(_Gateway, [], Got, Found) -> {ok, lists:reverse(Got), Found};
fetch_windows(Gateway, [{ID, From, To, Height, Tags} | Rest], Got, Found) ->
    Via = hb_util:bin(Gateway),
    case {optional_tag(<<"Archive-Format">>, Tags), optional_tag(<<"Last-Assignment">>, Tags)} of
        {<<"2">>, Last} when is_binary(Last) ->
            fetch_windows(Gateway, Rest,
                [#{ id => ID, from => From, to => To, last => Last, height => Height,
                    via => Via } | Got], Found);
        {undefined, _} -> fetch_legacy_window(Gateway, {ID, From, To, Height}, Rest, Got, Found);
        Unknown ->
            ?event(warning, {foreign_follower_unknown_archive_format, {id, ID},
                {format, Unknown}}),
            fetch_windows(Gateway, Rest, Got, Found)
    end.

%% A 404 is this gateway not having unbundled the item yet: the window is
%% left for the next gateway, and the rest are still fetched here.
fetch_legacy_window(Gateway, {ID, From, To, Height}, Rest, Got, Found) ->
    try archived_ids(gateway(get, Gateway, "/raw/" ++ hb_util:list(ID), none, 60000)) of
        IDs ->
            fetch_windows(Gateway, Rest,
                [#{ id => ID, from => From, to => To, ids => IDs, height => Height,
                    via => hb_util:bin(Gateway) } | Got], Found)
    catch
        throw:{gateway_status, 404, _} -> fetch_windows(Gateway, Rest, Got, missing);
        Class:Reason -> {refused, lists:reverse(Got), Class, Reason}
    end.

%% Every archive transaction of P that S signed, mined at or above `Floor'
%% (`undefined': at any height), page by page.
archive_edges(Gateway, S, P, Floor, After) ->
    {Params, BlockArg, Vars} =
        case Floor of
            undefined -> {<<>>, <<>>, After};
            _ -> {<<",$m:Int">>, <<"block:{min:$m},">>, After#{ <<"m">> => Floor }}
        end,
    Query = <<"query($o:[String!],$p:[String!]!,$a:String", Params/binary,
        "){transactions(owners:$o,",
        "tags:[{name:\"Data-Protocol\",values:[\"ao-schedule-archive\"]},",
        "{name:\"Process\",values:$p}],", BlockArg/binary,
        "first:100,after:$a,sort:HEIGHT_ASC)",
        "{pageInfo{hasNextPage} edges{cursor node{id tags{name value} block{height}}}}}">>,
    Body = hb_json:encode(#{ <<"query">> => Query, <<"variables">> =>
        Vars#{ <<"o">> => [hb_util:human_id(S)], <<"p">> => [P] } }),
    Res = gateway(post, Gateway, "/graphql", Body, 15000),
    #{ <<"data">> := #{ <<"transactions">> := #{
        <<"pageInfo">> := #{ <<"hasNextPage">> := More }, <<"edges">> := Edges } } } =
        hb_json:decode(Res),
    case {More, lists:reverse(Edges)} of
        {true, [#{ <<"cursor">> := Cursor } | _]} ->
            Edges ++ archive_edges(Gateway, S, P, Floor, #{ <<"a">> => Cursor });
        _ -> Edges
    end.

%% One gateway request: the body of a 200, else throws
%% `{gateway_status, Status, RetryAfterMs}'.
gateway(Method, Gateway, Path, Body, Timeout) ->
    Request =
        case Method of
            get -> {Gateway ++ Path, []};
            post -> {Gateway ++ Path, [], "application/json", Body}
        end,
    case hb_http_gate:httpc_request(Method, Request, [{timeout, Timeout}],
            [{body_format, binary}], #{}) of
        {ok, {{_, 200, _}, _, Res}} -> Res;
        {ok, {{_, Status, _}, Headers, _}} ->
            throw({gateway_status, Status, retry_after_ms(Headers)});
        {error, Reason} -> throw({gateway_unreachable, Reason})
    end.

%% A `Retry-After' in seconds, as milliseconds; 0 when absent or a date.
retry_after_ms(Headers) ->
    case catch list_to_integer(string:trim(
            proplists:get_value("retry-after", Headers, ""))) of
        Secs when is_integer(Secs), Secs >= 0 -> Secs * 1000;
        _ -> 0
    end.

%% @doc A window is confirmed when its block is `Depth' deep, inclusion
%% counting as the first (`dev_scheduler_uploader:window_confirmed/4').
window_confirmed(#{ <<"height">> := H }, Height, Depth, _) when is_integer(H), H >= 0 ->
    Height - H + 1 >= Depth;
window_confirmed(_, _, _, _) -> false.

tag(Name, Tags) ->
    case optional_tag(Name, Tags) of
        undefined -> throw({archive_tag_missing, Name});
        V -> V
    end.

optional_tag(Name, Tags) ->
    case [ V || #{ <<"name">> := N, <<"value">> := V } <- Tags, N =:= Name ] of
        [V | _] -> V;
        [] -> undefined
    end.

%% @doc The message IDs an archive's data holds (`dev_scheduler_uploader'
%% `bundle_data/1'): each item's own ID, and the `Message-Id' of an item that
%% wraps an httpsig-signed message as JSON.
archived_ids(<<Count:256/little, Rest/binary>>) ->
    IndexSize = Count * 64,
    <<Index:IndexSize/binary, Items/binary>> = Rest,
    Entries = [ {Size, ID} || <<Size:256/little, ID:32/binary>> <= Index ],
    archived_ids(Entries, Items).
archived_ids([], _) -> [];
archived_ids([{Size, ID} | Rest], Items) ->
    <<Item:Size/binary, More/binary>> = Items,
    {ok, _, #tx{ tags = Tags }} = ar_bundles:deserialize_header(Item),
    Wrapped = [ V || {<<"Message-Id">>, V} <- Tags ],
    [hb_util:human_id(ID) | Wrapped] ++ archived_ids(Rest, More).

%%% Index and markers ---------------------------------------------------------

%% The outbox entries of each `{N, Taken}' slot, read from the replica's
%% stored results of the slot, the entries its input took, and the new
%% `indexed' mark (the last slot): one write, one flush.
write_entries(P, Ready, Proc, ROpts, Opts) ->
    NS = ns(P, Opts),
    Origin = lib_process_delivery:origin(P, Proc, ROpts),
    ProcID = lib_process:process_id(Proc, #{}, ROpts),
    Rows =
        maps:from_list(lists:append(
            [ [ {entry_path(NS, N, K),
                 term_to_binary(#{ <<"entry">> => E, <<"origin">> => Origin })}
              || {K, E} <- maps:to_list(outbox(results(ProcID, N, ROpts), ROpts)) ]
              ++ [ {taken_path(NS, ID), integer_to_binary(N)} || ID <- Taken ]
            || {N, Taken} <- Ready ])),
    {Last, _} = lists:last(Ready),
    Store = store(Opts),
    ok = hb_store:write(Store, Rows#{ indexed_path(NS) => integer_to_binary(Last) }, Opts),
    hb_store:flush(Store, Opts).

%% A computed slot's results, as stored: without materializing its state.
results(ProcID, N, ROpts) ->
    {ok, Results} = lib_process_cache:read_results(ProcID, N, ROpts),
    Results.

outbox(Results, Opts) ->
    Entries = lib_process_cache:outbox_entries(
        #{ <<"lower">> => false,
           <<"outbox">> => hb_maps:get(<<"outbox">>, Results, #{}, Opts) }, Opts),
    case Entries of
        L when is_list(L) ->
            maps:from_list(lists:zip(
                [ integer_to_binary(I) || I <- lists:seq(1, length(L)) ], L));
        M -> M
    end.

entry(P, Slot, Key, Opts) ->
    Req = #{ <<"read">> => entry_path(ns(P, Opts), hb_util:int(Slot), hb_util:bin(Key)),
        <<"exact">> => true },
    case hb_store:read(store(Opts), Req, Opts) of
        {ok, Bin} -> {ok, binary_to_term(Bin, [safe])};
        _ -> not_found
    end.

indexed(P, Opts) ->
    Req = #{ <<"read">> => indexed_path(ns(P, Opts)), <<"exact">> => true },
    case hb_store:read(store(Opts), Req, Opts) of
        {ok, Bin} -> hb_util:int(Bin);
        _ -> -1
    end.

taken(P, ID, Opts) ->
    Req = #{ <<"read">> => taken_path(ns(P, Opts), ID), <<"exact">> => true },
    case hb_store:read(store(Opts), Req, Opts) of
        {ok, _} -> true;
        _ -> false
    end.

forked(S, Opts) ->
    Req = #{ <<"read">> => fork_path(S), <<"exact">> => true },
    case hb_store:read(store(Opts), Req, Opts) of
        {ok, _} -> true;
        _ -> false
    end.

%% Keep both signed assignments as evidence; refuse all of S until an
%% operator clears the marker.
freeze(F = #{ s := S, p := P, opts := Opts }, N, Archived, Served) ->
    Evidence = hb_json:encode(#{ <<"process">> => P, <<"slot">> => N,
        <<"served">> => hb_message:id(Served, signed, Opts), <<"archived">> => Archived }),
    ok = hb_store:write(store(Opts), #{ fork_path(S) => Evidence }, Opts),
    ok = hb_store:flush(store(Opts), Opts),
    ?event(error, {foreign_scheduler_forked, {scheduler, S}, {process, P}, {slot, N}}),
    F#{ stopped => true, stop => #{ <<"slot">> => N, <<"reason">> => <<"the scheduler forked its schedule">>,
        <<"at">> => erlang:system_time(millisecond) } }.

stop(F = #{ p := P }, N, Why) ->
    ?event(error, {foreign_follower_stopped, {process, P}, {slot, N}, {why, Why}}),
    F#{ stopped => true, stop => #{ <<"slot">> => N, <<"reason">> => hb_util:bin(Why),
        <<"at">> => erlang:system_time(millisecond) } }.

store(Opts) ->
    hb_opts:get(scheduler_store, hb_opts:get(store, no_viable_store, Opts), Opts).

%% `P' is a process ID, or the namespace of its index (`ns/2').
entry_path(P, N, Key) ->
    hb_path:to_binary([?PREFIX, <<"admission-entries">>, seg(P),
        integer_to_binary(N), Key]).
taken_path(P, ID) ->
    hb_path:to_binary([?PREFIX, <<"admission-taken">>, seg(P), ID]).
indexed_path(P) ->
    hb_path:to_binary([?PREFIX, <<"admission-indexed">>, seg(P)]).
unit_path(P) ->
    hb_path:to_binary([?PREFIX, <<"admission-unit">>, hb_util:human_id(P)]).
reverified_path(P) ->
    hb_path:to_binary([?PREFIX, <<"admission-reverified">>, hb_util:human_id(P)]).

seg(P) when byte_size(P) =:= 32 -> hb_util:human_id(P);
seg(P) -> P.
fork_path(S) ->
    hb_path:to_binary([?PREFIX, <<"admission-forks">>, hb_util:human_id(S)]).

%%% Tests ---------------------------------------------------------------------

archived_ids_round_trip_test() ->
    W = ar_wallet:new(),
    Plain = ar_bundles:sign_item(#tx{ format = ans104, data = <<"a">>, data_size = 1,
        tags = [] }, W),
    Wrapped = ar_bundles:sign_item(#tx{ format = ans104, data = <<"{}">>, data_size = 2,
        tags = [{<<"Message-Id">>, <<"wrapped-id">>}] }, W),
    {undefined, Data} = ar_bundles:serialize_bundle(list, [Plain, Wrapped], false),
    IDs = archived_ids(Data),
    ?assert(lists:member(hb_util:human_id(ar_bundles:id(Plain, signed)), IDs)),
    ?assert(lists:member(<<"wrapped-id">>, IDs)).

window_depth_test() ->
    ?assert(window_confirmed(#{ <<"height">> => 98 }, 100, 3, true)),
    ?assertNot(window_confirmed(#{ <<"height">> => 99 }, 100, 3, true)),
    ?assertNot(window_confirmed(null, 100, 3, true)).

fork_is_detected_test() ->
    F = #{ windows => [#{ id => <<"w">>, from => 0, to => 4, ids => [<<"a1">>] }] },
    ?assertEqual(ok, archived(2, <<"a1">>, F)),
    ?assertEqual({fork, [<<"w">>]}, archived(2, <<"a2">>, F)),
    ?assertEqual(not_yet, archived(5, <<"a1">>, F)).

%% S archives both forks: one confirmed window over the slot holding another
%% assignment is a fork, however many hold ours.
fork_in_any_window_is_a_fork_test() ->
    F = #{ windows => [#{ id => <<"w1">>, from => 0, to => 4, ids => [<<"a1">>] },
                       #{ id => <<"w2">>, from => 2, to => 6, ids => [<<"a2">>] }] },
    ?assertEqual({fork, [<<"w1">>, <<"w2">>]}, archived(2, <<"a1">>, F)),
    ?assertEqual({fork, [<<"w1">>, <<"w2">>]}, archived(2, <<"a2">>, F)),
    ?assertEqual(ok, archived(1, <<"a1">>, F)).

%% An input is judged by our door, not by what S wrote beside it: a stamped
%% body our door does not admit is an ordinary input, and stops the follower
%% when S attached `admit-*' to it.
input_is_judged_by_our_door_test() ->
    Opts = #{},
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Bare = #{ <<"body">> => #{ <<"from-process">> => <<"x">> } },
    ?assertEqual({ok, []}, readmit(Bare, P, Opts, Opts)),
    ?assertMatch({refused, _}, readmit(Bare#{ <<"admit-process">> => <<"x">>,
        <<"admit-scheduler">> => <<"x">>, <<"admit-policy">> => <<"trusted">> }, P, Opts, Opts)),
    ?assertEqual({ok, []}, readmit(#{ <<"body">> => #{ <<"action">> => <<"x">> } }, P, Opts, Opts)).

%% @doc An input delivered by a scheduler outside this node's graph (a
%% stranger's node pushing into a process we verify) is verified by
%% re-execution like any untrusted scheduler: never `none', which stopped the
%% follower for good once the sender's scheduler had admitted it. While the
%% stranger cannot be located (no peer entry, no location record) it waits.
stranger_input_waits_test() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Stranger = ar_wallet:new(),
    StrangerAddr = hb_util:human_id(ar_wallet:to_address(Stranger)),
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => [Store],
        <<"gateway">> => <<"http://127.0.0.1:1">>,
        <<"routes">> => [#{ <<"template">> => <<"/graphql">>,
            <<"nodes">> => [#{ <<"prefix">> => <<"http://127.0.0.1:1">> }] }],
        <<"scheduler-admission">> => #{ <<"peers">> => [] } },
    Sender = hb_message:commit(#{ <<"type">> => <<"Process">>, <<"scheduler">> => StrangerAddr },
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>),
    {ok, _} = hb_cache:write(Sender, Opts),
    SenderID = hb_util:human_id(hb_message:id(Sender, all, Opts)),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Body = hb_message:commit(#{ <<"target">> => P, <<"action">> => <<"Credit-Notice">>,
        <<"from-process">> => SenderID, <<"from-slot">> => 3, <<"from-outbox-key">> => <<"1">>,
        <<"from-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)),
        <<"from-scheduler">> => StrangerAddr }, #{ <<"priv-wallet">> => Stranger }, <<"httpsig@1.0">>),
    ?assertEqual(undefined, dev_scheduler_admission:location(StrangerAddr, Opts)),
    ?assertEqual(not_yet, readmit(#{ <<"body">> => Body, <<"admit-process">> => SenderID }, P, Opts, Opts)),
    % As a push to our own door (not a schedule we verify) it admits nothing.
    {ok, Admitted} = dev_scheduler_admission:admit(P, Body, Opts),
    ?assertEqual(#{}, dev_scheduler_admission:keys(Admitted, Opts)).

%% A genuine input names its outbox entry once: the same entry in a later
%% slot of P stops the follower.
entry_taken_once_test() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Peer = ar_wallet:new(),
    PeerAddr = hb_util:human_id(ar_wallet:to_address(Peer)),
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => [Store],
        <<"scheduler-admission">> => #{ <<"peers">> =>
            [#{ <<"address">> => PeerAddr, <<"policy">> => <<"trusted">> }] } },
    Sender = hb_message:commit(#{ <<"type">> => <<"Process">>, <<"scheduler">> => PeerAddr },
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>),
    {ok, _} = hb_cache:write(Sender, Opts),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Body = hb_message:commit(#{ <<"target">> => P, <<"action">> => <<"Credit-Notice">>,
        <<"from-process">> => hb_util:human_id(hb_message:id(Sender, all, Opts)),
        <<"from-slot">> => 3, <<"from-outbox-key">> => <<"1">>,
        <<"from-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)),
        <<"from-scheduler">> => PeerAddr }, #{ <<"priv-wallet">> => Peer }, <<"httpsig@1.0">>),
    {ok, [ID]} = readmit(#{ <<"body">> => Body }, P, Opts, Opts),
    % Taken by an earlier slot of the same batch, not written yet.
    ?assertMatch({refused, _}, readmit(#{ <<"body">> => Body }, P, Opts, Opts, [ID])),
    ok = hb_store:write(store(Opts), #{ taken_path(P, ID) => <<"4">> }, Opts),
    ?assertMatch({refused, _}, readmit(#{ <<"body">> => Body }, P, Opts, Opts)).

%% An input from a sender whose own schedule is not verified yet (its
%% scheduler has put no window of it on Arweave, so none of its entries is
%% indexed) waits: the slot is `not_yet', never refused, and the follower
%% goes on once the sender's windows land (the archived set is closed under
%% "sends to", `dev_scheduler_uploader').
unarchived_sender_waits_test() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Peer = ar_wallet:new(),
    PeerAddr = hb_util:human_id(ar_wallet:to_address(Peer)),
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => [Store],
        <<"scheduler-admission">> => #{ <<"peers">> =>
            [#{ <<"address">> => PeerAddr, <<"policy">> => <<"verified">> }] } },
    Sender = hb_message:commit(#{ <<"type">> => <<"Process">>, <<"scheduler">> => PeerAddr },
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>),
    {ok, _} = hb_cache:write(Sender, Opts),
    SenderID = hb_util:human_id(hb_message:id(Sender, all, Opts)),
    % The sender's follower has indexed nothing.
    Follower = hb_name:singleton({?MODULE, SenderID}, fun() -> receive stop -> ok end end),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Body = hb_message:commit(#{ <<"target">> => P, <<"action">> => <<"Credit-Notice">>,
        <<"from-process">> => SenderID,
        <<"from-slot">> => 3, <<"from-outbox-key">> => <<"1">>,
        <<"from-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)),
        <<"from-scheduler">> => PeerAddr }, #{ <<"priv-wallet">> => Peer }, <<"httpsig@1.0">>),
    ?assertEqual(not_yet, readmit(#{ <<"body">> => Body }, P, Opts, Opts)),
    Follower ! stop,
    hb_name:unregister({?MODULE, SenderID}).

%% @doc A follower that stops says where and why, at `status/1' (served at
%% `/~scheduler@1.0/followers'), keeps its name rather than restarting at the
%% next push, and its process's pushes are told the reason (503, retried ten
%% minutes on); what a running follower waits on is shown too.
stopped_follower_is_reported_test() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Peer = ar_wallet:new(),
    PeerAddr = hb_util:human_id(ar_wallet:to_address(Peer)),
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => [Store],
        <<"scheduler-admission">> => #{ <<"peers">> =>
            [#{ <<"address">> => PeerAddr, <<"policy">> => <<"verified">> }] } },
    Sender = hb_message:commit(#{ <<"type">> => <<"Process">>, <<"scheduler">> => PeerAddr },
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>),
    {ok, _} = hb_cache:write(Sender, Opts),
    SenderID = hb_util:human_id(hb_message:id(Sender, all, Opts)),
    F = #{ p => SenderID, s => PeerAddr, indexed => 41, verified => 50, wanted => 60,
        progress => {0, 41, 2.5} },
    ok = publish_status(F#{ waiting => #{ <<"slot">> => 42, <<"on">> => <<"input">>,
        <<"process">> => <<"VBK">>, <<"process-slot">> => <<"273981">> } }),
    Row = fun() -> hd([R || R = #{ <<"process">> := X } <- status(Opts), X == SenderID]) end,
    ?assertMatch(#{ <<"state">> := <<"running">>, <<"indexed">> := 41, <<"rate">> := 2.5,
        <<"waiting">> := #{ <<"on">> := <<"input">>, <<"process-slot">> := <<"273981">> } }, Row()),
    ok = publish_status(stop(F, 42, <<"S admitted an input our door does not">>)),
    ?assertMatch(#{ <<"state">> := <<"stopped">>,
        <<"stopped">> := #{ <<"slot">> := 42, <<"reason">> := <<"S admitted an input our door does not">> } },
        Row()),
    % Its pushes are told why, not sent back to wait for a follower that never moves.
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Body = hb_message:commit(#{ <<"target">> => P, <<"action">> => <<"Credit-Notice">>,
        <<"from-process">> => SenderID, <<"from-slot">> => 45, <<"from-outbox-key">> => <<"1">>,
        <<"from-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)),
        <<"from-scheduler">> => PeerAddr }, #{ <<"priv-wallet">> => Peer }, <<"httpsig@1.0">>),
    ?assertThrow({refused, 503, <<"the sender's follower stopped at slot 42: ", _/binary>>,
        #{ <<"retry-after">> := ?STOPPED_RETRY_S }},
        dev_scheduler_admission:check(P, Body, Opts)),
    % A stopped follower keeps its name.
    Pid = spawn(fun() -> stopped(F) end),
    Pid ! {wanted, 99},
    timer:sleep(50),
    ?assert(is_process_alive(Pid)),
    exit(Pid, kill),
    ets:delete(?STATUS, SenderID).

%% @doc A pass that fails every time is shown with its error and since when,
%% not only logged: a follower neither stopped nor waiting is otherwise
%% invisible. A pass that succeeds clears it.
failing_pass_is_reported_test() ->
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    % No replica directory: every pass crashes.
    Broken = #{ p => P, s => <<"S">>, indexed => -1, wanted => -1 },
    F1 = attempt(Broken),
    ok = publish_status(F1),
    [Row] = [R || R = #{ <<"process">> := X } <- status(#{}), X == P],
    ?assertMatch(#{ <<"state">> := <<"running">>,
        <<"last-error">> := #{ <<"class">> := <<"error">>, <<"reason">> := _ },
        <<"failing-since">> := Since } when is_integer(Since), Row),
    % The first failure is kept as `failing-since' across later failures.
    ?assertEqual(maps:get(failing_since, F1), maps:get(failing_since, attempt(F1))),
    ets:delete(?STATUS, P).

%% A push naming an entry of a slot the sender's follower has already
%% verified and indexed, whose outbox holds no such entry, is refused for good
%% (403), never told to wait (503) for ever.
entry_missing_from_indexed_slot_is_refused_test() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => [Store] },
    S = hb_util:human_id(ar_wallet:to_address(ar_wallet:new())),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Follower = hb_name:singleton({?MODULE, P}, fun() -> receive stop -> ok end end),
    Stamps = fun(Slot) -> #{ <<"admit-process">> => P, <<"admit-slot">> => Slot,
        <<"admit-outbox-key">> => <<"1">>,
        <<"admit-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)) } end,
    Check = fun(Slot) ->
        try check(S, Stamps(Slot), #{}, crypto:strong_rand_bytes(32), Opts)
        catch throw:Refused -> Refused
        end
    end,
    ok = hb_store:write(store(Opts), #{ indexed_path(P) => <<"5">> }, Opts),
    ?assertMatch({refused, 403, <<"sender's verified outbox has no such entry">>}, Check(5)),
    % A slot past what is indexed still waits.
    ?assertMatch({refused, 503, _}, Check(6)),
    Follower ! stop,
    hb_name:unregister({?MODULE, P}).

%% A sender's archive is its scheduler's windows, never its spawn: a sender
%% spawned as an httpsig message has windows like any other (Loan Wolf v3 on
%% public, from slot 0), and the `admission-unarchived' marker an earlier
%% build wrote for one stopped every process it ever sent to (WIN at 188593,
%% YAP at 61928, 2026-12-07). The marker is ignored: a push of such a sender
%% waits for its slot to be verified, like any other.
spawn_format_does_not_refuse_a_sender_test() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => [Store] },
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    S = hb_util:human_id(ar_wallet:to_address(ar_wallet:new())),
    Follower = hb_name:singleton({?MODULE, P}, fun() -> receive stop -> ok end end),
    Marker = hb_path:to_binary([?PREFIX, <<"admission-unarchived">>, P]),
    ok = hb_store:write(store(Opts), #{ Marker => <<"not-ans104">> }, Opts),
    Stamps = #{ <<"admit-process">> => P, <<"admit-slot">> => 3,
        <<"admit-outbox-key">> => <<"1">>,
        <<"admit-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)) },
    ?assertMatch({refused, 503, _},
        try check(S, Stamps, #{}, crypto:strong_rand_bytes(32), Opts)
        catch throw:Refused -> Refused
        end),
    Follower ! stop,
    hb_name:unregister({?MODULE, P}).

%% A cross-node push is the entry its sender computed plus the keys its
%% deliverer adds: admitted with its `gas-forward' stamp, whatever units it
%% names (the gas hook bills only what a signature commits), and still
%% refused 403 when what was computed differs.
stamped_push_is_the_verified_entry_test() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => [Store] },
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    [P, Target] = [Id(), Id()],
    S = hb_util:human_id(ar_wallet:to_address(ar_wallet:new())),
    Entry = #{ <<"target">> => Target, <<"action">> => <<"Credit-Notice">>,
        <<"quantity">> => <<"5">> },
    EntryID = hb_message:id(Entry, all, Opts),
    Origin = #{ <<"process">> => P, <<"from-uncommitted">> => Id(), <<"from-base">> => Id(),
        <<"from-scheduler">> => S, <<"from-authority">> => S },
    ok = hb_store:write(store(Opts), #{ entry_path(P, 3, <<"1">>) =>
        term_to_binary(#{ <<"entry">> => Entry, <<"origin">> => Origin }) }, Opts),
    Stamps = #{ <<"admit-process">> => P, <<"admit-slot">> => 3,
        <<"admit-outbox-key">> => <<"1">>, <<"admit-entry">> => EntryID },
    Send = fun(Body, Sent) ->
        Augmented = lib_process_delivery:augment_message(Origin#{ <<"from-slot">> => 3,
            <<"from-outbox-key">> => <<"1">>, <<"from-entry">> => EntryID }, Body, Opts),
        hb_message:commit(maps:merge(Augmented, Sent),
            #{ <<"priv-wallet">> => ar_wallet:new() }, <<"ans104@1.0">>)
    end,
    Deliver = fun(Body, Forward) -> Send(Body, #{ <<"gas-forward">> => Forward }) end,
    Check = fun(Req) ->
        try check(S, Stamps, Req, Target, Opts)
        catch throw:Refused -> Refused
        end
    end,
    ?assertEqual(ok, Check(Deliver(Entry, <<"1050">>))),
    ?assertEqual(ok, Check(Deliver(Entry, <<"99999999">>))),
    % An answer: no units, and the slot it answers.
    ?assertEqual(ok, Check(Send(Entry, #{ <<"gas-forward">> => <<"0">>, <<"gas-origin">> => <<"12">> }))),
    ?assertEqual({refused, 403, <<"message is not the verified entry">>},
        Check(Deliver(Entry#{ <<"quantity">> => <<"6">> }, <<"1050">>))),
    ?assertEqual({refused, 403, <<"message is not the verified entry">>},
        Check(Deliver(Entry#{ <<"extra">> => <<"x">> }, <<"1050">>))).

%% A slot the follower must index that its replica no longer holds (pruned to
%% the cold tier and not readable back) is verified again from the sender's
%% schedule, and indexed again with it: the index and the replica are one
%% unit (`reset_unit/3'). The follower carries on, never stopped and never a
%% failed pass for ever, as WIN, YAP and a PUSD lane on Paralith were
%% (2026-12-10).
gone_slot_is_verified_again_test() ->
    {F, Verified, Cursor} = unit_fixture(),
    R = #{ opts => #{ <<"store">> => [Verified] }, slot => 9, verified => Verified,
        cursor => Cursor, proc => #{} },
    F2 = index(5, 9, R, F#{ indexed => 4 }),
    ?assertNot(maps:get(stopped, F2, false)),
    ?assertEqual(-1, maps:get(indexed, F2)),
    ?assertEqual({error, enoent}, file:read_file(Cursor)),
    ?assertNotEqual({ok, <<"1">>}, hb_store:read(Verified, <<"kept">>, #{})),
    #{ p := P, dir := Dir, opts := Opts } = F,
    ?assertEqual(unit(P, Opts), replica_unit(Dir, P)),
    ?assertEqual(-1, indexed(P, Opts)).

%% A follower whose replica has state and whose index has none (or the other
%% way round) resets both before it computes anything: a fresh index beside
%% an old replica crashed every pass, computing below the replica's pruned
%% states (RNG lane test, 2026-12-13: 169 passes in 50 minutes).
index_and_replica_are_one_unit_test() ->
    {F = #{ p := P, dir := Dir, opts := Opts }, Verified, Cursor} = unit_fixture(),
    F2 = one_unit(F),
    ?assertMatch(#{ <<"reason">> := <<"the index and the replica disagree">> },
        maps:get(reset, F2)),
    ?assertEqual({error, enoent}, file:read_file(Cursor)),
    ?assertNotEqual({ok, <<"1">>}, hb_store:read(Verified, <<"kept">>, #{})),
    U = unit(P, Opts),
    ?assertEqual(U, replica_unit(Dir, P)),
    % One unit now: nothing more is reset.
    ?assertNot(maps:is_key(reset, one_unit(maps:remove(reset, F2)))),
    % A replica of another unit (written by hand, or its file lost) resets both.
    ok = write_replica_unit(Dir, P, <<"other">>),
    ?assertMatch(#{ reset := _ }, one_unit(maps:remove(reset, F2))),
    ?assertNotEqual(U, unit(P, Opts)).

%% An index and a replica from before units, both with state, are one unit
%% as they stand: the index's rows stay where they are and stay believed.
legacy_index_and_replica_are_kept_test() ->
    {F = #{ p := P, dir := Dir, opts := Opts }, Verified, _Cursor} = unit_fixture(),
    ok = hb_store:write(store(Opts), #{ indexed_path(P) => <<"7">> }, Opts),
    F2 = one_unit(F),
    ?assertNot(maps:is_key(reset, F2)),
    ?assertEqual(<<"legacy">>, unit(P, Opts)),
    ?assertEqual(<<"legacy">>, replica_unit(Dir, P)),
    ?assertEqual(7, indexed(P, Opts)),
    ?assertEqual({ok, <<"1">>}, hb_store:read(Verified, <<"kept">>, #{})).

%% `scheduler-follower-reverify' resets a process's unit once per tag.
operator_reverify_resets_once_per_tag_test() ->
    {F = #{ p := P, opts := Opts0 }, _Verified, _Cursor} = unit_fixture(),
    ok = hb_store:write(store(Opts0), #{ indexed_path(P) => <<"7">> }, Opts0),
    F1 = one_unit(F),
    ?assertEqual(<<"legacy">>, unit(P, Opts0)),
    Opts = Opts0#{ <<"scheduler-follower-reverify">> => [<<P/binary, ":asof">>] },
    F2 = one_unit(maps:remove(reset, F1#{ opts => Opts })),
    ?assertMatch(#{ <<"reason">> := <<"the operator asked (asof)">> }, maps:get(reset, F2)),
    ?assertEqual(-1, indexed(P, Opts)),
    ?assertNot(maps:is_key(reset, one_unit(maps:remove(reset, F2)))).

%% A follower of a fresh process: an index store, and a replica directory
%% whose verified store and cursor have state.
unit_fixture() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Opts = #{ <<"store">> => [Store] },
    Dir = <<"cache-mainnet/test-follower-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Base = <<Dir/binary, "/", P/binary>>,
    Verified = lib_bridge_replica:lmdb(Base),
    ok = filelib:ensure_dir(binary_to_list(<<Base/binary, "/">>)),
    ok = hb_store:start([Verified]),
    ok = hb_store:write(Verified, #{ <<"kept">> => <<"1">> }, #{}),
    ok = hb_store:flush(Verified, #{}),
    Cursor = <<Base/binary, ".cursor.json">>,
    ok = file:write_file(Cursor, <<"{\"layout\":2,\"slot\":9,\"computed\":-1}">>),
    F = (archive_state([]))#{ p => P, dir => Dir, opts => Opts },
    {F, Verified, Cursor}.

%% A replica verifying below the index (after a re-verify) passes again at
%% once, and so does a pass that indexed further while a wanted slot is still
%% ahead; one that made no progress waits `poll-ms' or `idle-poll-ms'.
catch_up_passes_at_once_test() ->
    F = #{ indexed => 10, wanted => 0, poll => 600000, idle_poll => 900000 },
    ?assertEqual(?CATCHUP_MS, interval(10, F#{ verified => 5 })),
    ?assertEqual(900000, interval(10, F#{ verified => 10 })),
    ?assertEqual(600000, interval(10, F#{ verified => 10, wanted => 11 })),
    ?assertEqual(?CATCHUP_MS, interval(4, F#{ verified => 10, wanted => 11 })),
    ?assertEqual(900000, interval(4, F#{ verified => 10, wanted => 10 })),
    ?assertEqual(900000, interval(10, F)).

%% A follower halted on another process's input wants that slot from the
%% other process's follower, and is ready the moment that follower indexed it.
input_wait_wants_the_dependency_slot_test() ->
    ensure_progress_table(),
    D = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Dep = hb_name:singleton({?MODULE, D}, fun() -> receive stop -> ok end end),
    F = #{ p => hb_util:human_id(crypto:strong_rand_bytes(32)),
        waiting => #{ <<"slot">> => 22, <<"on">> => <<"input">>,
            <<"process">> => D, <<"process-slot">> => 3249 } },
    ?assertEqual({D, 3249}, waits_on(F)),
    ?assertEqual(none, waits_on(F#{ waiting => none })),
    ?assertEqual(none, waits_on(F#{ waiting => #{ <<"on">> => <<"input">>,
        <<"process">> => null, <<"process-slot">> => null } })),
    ok = want_dependency(F),
    {messages, Msgs} = erlang:process_info(Dep, messages),
    ?assertEqual([{wanted, 3249}], Msgs),
    ?assertNot(dependency_indexed(F)),
    ok = publish_status(#{ p => D, s => <<"S">>, indexed => 3248 }),
    ?assertNot(dependency_indexed(F)),
    ok = publish_status(#{ p => D, s => <<"S">>, indexed => 3249 }),
    ?assert(dependency_indexed(F)),
    Dep ! stop,
    hb_name:unregister({?MODULE, D}),
    ets:delete(?STATUS, D).

%% A follower state for the archive tests, reading through `Gateways'.
archive_state(Gateways) ->
    #{ p => hb_util:human_id(crypto:strong_rand_bytes(32)),
       s => hb_util:human_id(crypto:strong_rand_bytes(32)),
       opts => #{}, depth => 3, poll => 5000, idle_poll => ?DEFAULT_IDLE_POLL_MS,
       archive_poll => ?DEFAULT_ARCHIVE_POLL_MS, archive_at => now_ms(),
       gateways => gateways(#{ <<"scheduler-follower-gateways">> => Gateways }),
       indexed => -1, wanted => -1, windows => [] }.

%% A gateway answering `Route(Method, Path)' with `{Status, Headers, Body}',
%% telling `Test' of every request as `{gateway_hit, Name, Path}'.
stub_gateway(Name, Route, Test) ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, Listen} = gen_tcp:listen(0,
        [binary, {active, false}, {reuseaddr, true}, {packet, http_bin}]),
    {ok, Port} = inet:port(Listen),
    Pid = spawn_link(fun() -> stub_accept(Listen, Name, Route, Test) end),
    {<<"http://localhost:", (integer_to_binary(Port))/binary>>, Pid}.

stub_accept(Listen, Name, Route, Test) ->
    case gen_tcp:accept(Listen) of
        {ok, Socket} ->
            stub_serve(Socket, Name, Route, Test),
            stub_accept(Listen, Name, Route, Test);
        {error, _} -> ok
    end.

stub_serve(Socket, Name, Route, Test) ->
    {ok, {http_request, Method, {abs_path, Path}, _}} = gen_tcp:recv(Socket, 0, 5000),
    ok = stub_body(Socket, 0),
    Test ! {gateway_hit, Name, Path},
    {Status, Headers, Body} = Route(Method, Path),
    gen_tcp:send(Socket, [<<"HTTP/1.1 ">>, integer_to_binary(Status), <<" X\r\n">>,
        [ [K, <<": ">>, V, <<"\r\n">>] || {K, V} <- Headers ],
        <<"content-length: ">>, integer_to_binary(byte_size(Body)),
        <<"\r\nconnection: close\r\n\r\n">>, Body]),
    gen_tcp:close(Socket).

stub_body(Socket, Length) ->
    case gen_tcp:recv(Socket, 0, 5000) of
        {ok, {http_header, _, 'Content-Length', _, Value}} ->
            stub_body(Socket, binary_to_integer(Value));
        {ok, http_eoh} ->
            ok = inet:setopts(Socket, [{packet, raw}]),
            case Length of
                0 -> ok;
                _ -> {ok, _} = gen_tcp:recv(Socket, Length, 5000), ok
            end;
        {ok, _} -> stub_body(Socket, Length)
    end.

hits(Name) ->
    receive {gateway_hit, Name, _} -> 1 + hits(Name) after 200 -> 0 end.

stop_stubs(Pids) -> [ begin unlink(P), exit(P, kill) end || P <- Pids ].

%% A gateway that rate-limits is not asked again before its `Retry-After' and
%% the read neither crashes nor changes the windows (they fail closed); each
%% refusal in a row doubles the wait, which `Retry-After' can only lengthen.
rate_limit_backs_off_test_() ->
    {timeout, 30, fun rate_limit_backs_off/0}.
rate_limit_backs_off() ->
    Limited = fun(_, _) -> {429, [{<<"retry-after">>, <<"120">>}], <<"Too Many Requests">>} end,
    {URL, Pid} = stub_gateway(limited, Limited, self()),
    F = archive_state([URL]),
    Now = now_ms(),
    F1 = with_windows(F, Now),
    ?assertEqual(1, hits(limited)),
    ?assertEqual([], maps:get(windows, F1)),
    [G1] = maps:get(gateways, F1),
    ?assertEqual(Now + 120000, maps:get(not_before, G1)),
    ?assertEqual(Now + 120000, maps:get(archive_at, F1)),
    % Asked again before Retry-After: no request at all.
    ?assertEqual(F1, with_windows(F1, Now + 60000)),
    ?assertEqual(0, hits(limited)),
    Later = Now + 120000,
    % The test's clock jumps past the refusal; the node-wide gate's cannot.
    hb_http_gate:reset(),
    F2 = with_windows(F1, Later),
    ?assertEqual(1, hits(limited)),
    [G2] = maps:get(gateways, F2),
    ?assertEqual(2 * maps:get(backoff, G1), maps:get(backoff, G2)),
    ?assertEqual(Later + 120000, maps:get(not_before, G2)),
    % The index waits on the archive rather than failing.
    ?assertEqual(not_yet, archived(0, <<"a">>, F2)),
    % A short Retry-After never shortens the backoff below its floor.
    ?assertEqual(Now + ?MIN_GATEWAY_BACKOFF,
        maps:get(not_before, back_off(#{ backoff => 0, not_before => Now }, 7000, Now))),
    ?assertEqual(7000, retry_after_ms([{"retry-after", "7"}])),
    ?assertEqual(0, retry_after_ms([{"retry-after", "Wed, 21 Oct 2015 07:28:00 GMT"}])),
    ?assertEqual(?MAX_GATEWAY_BACKOFF,
        maps:get(backoff, back_off(#{ backoff => ?MAX_GATEWAY_BACKOFF, not_before => Now }, 0, Now))),
    stop_stubs([Pid]).

%% A gateway that refuses (429 or 5xx) hands the read to the next one, which is
%% then asked first; the refusing one is backed off.
gateway_failover_test_() ->
    {timeout, 30, fun gateway_failover/0}.
gateway_failover() ->
    W = ar_wallet:new(),
    Assignment = ar_bundles:sign_item(#tx{ format = ans104, data = <<"a">>,
        data_size = 1, tags = [] }, W),
    AssignmentID = hb_util:human_id(ar_bundles:id(Assignment, signed)),
    {undefined, Data} = ar_bundles:serialize_bundle(list, [Assignment], false),
    WindowID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Edges = hb_json:encode(#{ <<"data">> => #{ <<"transactions">> => #{
        <<"pageInfo">> => #{ <<"hasNextPage">> => false },
        <<"edges">> => [#{ <<"cursor">> => <<"c">>, <<"node">> => #{
            <<"id">> => WindowID,
            <<"tags">> => [#{ <<"name">> => <<"From-Slot">>, <<"value">> => <<"0">> },
                           #{ <<"name">> => <<"To-Slot">>, <<"value">> => <<"0">> }],
            <<"block">> => #{ <<"height">> => 98 } } }] } } }),
    WindowPath = <<"/raw/", WindowID/binary>>,
    Good =
        fun('GET', <<"/height">>) -> {200, [], <<"100">>};
           ('POST', <<"/graphql">>) -> {200, [], Edges};
           ('GET', Path) when Path =:= WindowPath -> {200, [], Data};
           (_, _) -> {404, [], <<>>}
        end,
    {Down, DownPid} = stub_gateway(down, fun(_, _) -> {503, [], <<>>} end, self()),
    {Limited, LimitedPid} = stub_gateway(limited,
        fun(_, _) -> {429, [{<<"retry-after">>, <<"7">>}], <<>>} end, self()),
    {Up, UpPid} = stub_gateway(up, Good, self()),
    F = archive_state(<<Down/binary, ",", Limited/binary, ",", Up/binary>>),
    Now = now_ms(),
    F1 = with_windows(F, Now),
    ?assertEqual(1, hits(down)),
    ?assertEqual(1, hits(limited)),
    ?assertEqual(3, hits(up)),
    ?assertMatch([#{ id := WindowID, from := 0, to := 0 }], maps:get(windows, F1)),
    ?assertEqual(ok, archived(0, AssignmentID, F1)),
    % The order stays as listed: answering does not promote a fallback.
    ?assertEqual([Down, Limited, Up], [ U || #{ url := U } <- maps:get(gateways, F1) ]),
    [#{ not_before := DownAt }, #{ not_before := LimitedAt }, _] = maps:get(gateways, F1),
    ?assert(DownAt >= Now + ?MIN_GATEWAY_BACKOFF),
    ?assert(LimitedAt >= Now + ?MIN_GATEWAY_BACKOFF),
    ?assertEqual(Now + ?DEFAULT_ARCHIVE_POLL_MS, maps:get(archive_at, F1)),
    % Once their backoff has passed the first gateways are asked again, and
    % refuse again (each backoff doubles); a window already held is not
    % fetched again. The test's clock jumps past the refusals; the node-wide
    % gate's (`hb_http_gate') cannot, so it is cleared.
    hb_http_gate:reset(),
    F2 = with_windows(F1, Now + ?DEFAULT_ARCHIVE_POLL_MS),
    ?assertEqual(1, hits(down)),
    ?assertEqual(1, hits(limited)),
    ?assertEqual(2, hits(up)),
    ?assertEqual(maps:get(windows, F1), maps:get(windows, F2)),
    [#{ backoff := DownBackoff }, _, _] = maps:get(gateways, F2),
    ?assertEqual(2 * ?MIN_GATEWAY_BACKOFF, DownBackoff),
    stop_stubs([DownPid, LimitedPid, UpPid]).

%% One archive window over `From'..`To' (one signed item per slot), mined at
%% `Height' (`null': no block): `{WindowID, Edge, Data, AssignmentIDs}'.
archive_window(From, To, Height) ->
    W = ar_wallet:new(),
    Items = [ ar_bundles:sign_item(#tx{ format = ans104, data = integer_to_binary(S),
        data_size = byte_size(integer_to_binary(S)), tags = [] }, W)
        || S <- lists:seq(From, To) ],
    {undefined, Data} = ar_bundles:serialize_bundle(list, Items, false),
    WindowID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    {WindowID, edge(WindowID, From, To, Height), Data,
        [ hb_util:human_id(ar_bundles:id(I, signed)) || I <- Items ]}.

edge(WindowID, From, To, Height) ->
    #{ <<"cursor">> => WindowID, <<"node">> => #{ <<"id">> => WindowID,
        <<"tags">> => [#{ <<"name">> => <<"From-Slot">>, <<"value">> => integer_to_binary(From) },
                       #{ <<"name">> => <<"To-Slot">>, <<"value">> => integer_to_binary(To) }],
        <<"block">> => case Height of null -> null; _ -> #{ <<"height">> => Height } end } }.

edges_body(Edges) ->
    hb_json:encode(#{ <<"data">> => #{ <<"transactions">> => #{
        <<"pageInfo">> => #{ <<"hasNextPage">> => false }, <<"edges">> => Edges } } }).

%% A gateway listing `Edges' and serving the data of `Windows'.
archive_gateway(Edges, Windows) ->
    fun('GET', <<"/height">>) -> {200, [], <<"100">>};
       ('POST', <<"/graphql">>) -> {200, [], edges_body(Edges)};
       ('GET', <<"/raw/", ID/binary>>) ->
            case lists:keyfind(ID, 1, Windows) of
                {ID, _, Data, _} -> {200, [], Data};
                false -> {404, [], <<>>}
            end;
       (_, _) -> {404, [], <<>>}
    end.

%% 2026-11-16: arweave.net answered one read 429 and turbo-gateway.com, which
%% reports no block for any archive item, answered instead. Promoted to first,
%% it was the only gateway ever asked again, so no window was confirmed and
%% every push of the verified scheduler waited 503 for good. The gateway
%% listed first is asked again once its backoff has passed.
blockless_fallback_does_not_displace_first_gateway_test_() ->
    {timeout, 30, fun blockless_fallback_does_not_displace_first_gateway/0}.
blockless_fallback_does_not_displace_first_gateway() ->
    Mined = {WindowID, Edge, _, [AssignmentID]} = archive_window(0, 0, 98),
    Calls = counters:new(1, []),
    Arweave =
        fun(M, P) ->
            counters:add(Calls, 1, 1),
            case counters:get(Calls, 1) of
                1 -> {429, [], <<>>};
                _ -> (archive_gateway([Edge], [Mined]))(M, P)
            end
        end,
    {ArURL, ArPid} = stub_gateway(arweave, Arweave, self()),
    {TurboURL, TurboPid} = stub_gateway(turbo,
        archive_gateway([edge(WindowID, 0, 0, null)], [Mined]), self()),
    F = archive_state(<<ArURL/binary, ",", TurboURL/binary>>),
    Now = now_ms(),
    F1 = with_windows(F, Now),
    ?assertEqual(1, hits(arweave)),
    % height and graphql: nothing confirmed, nothing fetched.
    ?assertEqual(2, hits(turbo)),
    ?assertEqual([], maps:get(windows, F1)),
    ?assertEqual(not_yet, archived(0, AssignmentID, F1)),
    hb_http_gate:reset(),
    F2 = with_windows(F1, Now + ?DEFAULT_ARCHIVE_POLL_MS),
    ?assertEqual(3, hits(arweave)),
    ?assertEqual(0, hits(turbo)),
    ?assertMatch([#{ id := WindowID }], maps:get(windows, F2)),
    ?assertEqual(ok, archived(0, AssignmentID, F2)),
    stop_stubs([ArPid, TurboPid]).

%% A gateway that refuses part-way through a read keeps what it fetched, and
%% the next read asks only for the rest. Windows wholly at or below the
%% indexed slot, and the second, blockless listing arweave.net gives every
%% archive item, are never fetched.
partial_read_is_kept_test_() ->
    {timeout, 30, fun partial_read_is_kept/0}.
partial_read_is_kept() ->
    Old = {OldID, OldEdge, _, _} = archive_window(0, 3, 90),
    A = {AID, AEdge, _, [A4, _]} = archive_window(4, 5, 95),
    B = {BID, BEdge, _, [_, B7]} = archive_window(6, 7, 96),
    Windows = [Old, A, B],
    Edges = [OldEdge, AEdge, BEdge, edge(AID, 4, 5, null)],
    BPath = <<"/raw/", BID/binary>>,
    Flaky =
        fun('GET', Path) when Path =:= BPath -> {429, [{<<"retry-after">>, <<"1">>}], <<>>};
           (M, P) -> (archive_gateway(Edges, Windows))(M, P)
        end,
    {FlakyURL, FlakyPid} = stub_gateway(flaky, Flaky, self()),
    F = (archive_state([FlakyURL]))#{ indexed => 3 },
    Now = now_ms(),
    F1 = with_windows(F, Now),
    % height, graphql, A, then B refused: A is kept and Old never asked for.
    ?assertEqual(4, hits(flaky)),
    ?assertEqual([AID], [ maps:get(id, W) || W <- maps:get(windows, F1) ]),
    ?assertEqual(ok, archived(4, A4, F1)),
    ?assertEqual(not_yet, archived(7, B7, F1)),
    stop_stubs([FlakyPid]),
    {GoodURL, GoodPid} = stub_gateway(good, archive_gateway(Edges, Windows), self()),
    F2 = with_windows(F1#{ gateways := gateways(
        #{ <<"scheduler-follower-gateways">> => [GoodURL] }) }, Now + ?DEFAULT_ARCHIVE_POLL_MS),
    % height, graphql and B only.
    ?assertEqual(3, hits(good)),
    ?assertEqual(lists:sort([AID, BID]),
        lists:sort([ maps:get(id, W) || W <- maps:get(windows, F2) ])),
    ?assertNot(lists:member(OldID, [ maps:get(id, W) || W <- maps:get(windows, F2) ])),
    ?assertEqual(ok, archived(7, B7, F2)),
    stop_stubs([GoodPid]).

%% With no push waiting the follower polls at the idle interval; a push
%% refused for a slot not yet indexed brings the next pass to `poll-ms', and
%% it falls back to idle once that slot is indexed. Arweave is not read
%% between archive polls.
no_polling_when_nothing_pending_test() ->
    F = (archive_state([<<"http://localhost:1">>]))#{ indexed => 4, wanted => 4 },
    ?assertEqual(?DEFAULT_IDLE_POLL_MS, interval(4, F)),
    Now = now_ms(),
    Waiting = wanted(F#{ next_at => Now + ?DEFAULT_IDLE_POLL_MS }, 6, Now),
    ?assertEqual(Now + 5000, maps:get(next_at, Waiting)),
    ?assertEqual(5000, interval(4, Waiting)),
    % A push for a slot already indexed is not a reason to poll fast.
    ?assertEqual(?DEFAULT_IDLE_POLL_MS, interval(4, wanted(F#{ next_at => Now }, 3, Now))),
    ?assertEqual(?DEFAULT_IDLE_POLL_MS, interval(4, Waiting#{ indexed := 6 })),
    Read = Waiting#{ archive_at := Now + 1000 },
    ?assertEqual(Read, with_windows(Read, Now)).

%%% Batches and progress -------------------------------------------------------

%% A Lua process that sends one message a slot, its data the slot's count.
counting_sender(Opts) ->
    Script = <<
        "Count = Count or 0\n"
        "function compute(req)\n"
        "  Count = Count + 1\n"
        "  local value = tostring(Count)\n"
        "  return {\n"
        "    patches = { { path = '/count', value = value } },\n"
        "    results = { output = { data = value },\n"
        "      outbox = { { target = 'x', data = 'ping-' .. value } } }\n"
        "  }\n"
        "end\n"
    >>,
    Process = hb_process_test_vectors:lua_patch_process(Script, Opts),
    {ok, _} = hb_cache:write(Process, Opts),
    Process.

%% The options a replica computes under (`lib_bridge_replica:execution_opts/2'),
%% with `Target' as its `process-snapshot-target'.
replica_like_opts(Target) ->
    #{ <<"store">> => hb_test_utils:test_store(hb_store_lmdb),
       <<"priv-wallet">> => ar_wallet:new(),
       <<"process-state-blobs">> => true, <<"process-delta-cache">> => false,
       <<"process-snapshot-slots">> => 1000, <<"process-snapshot-time">> => false,
       <<"process-snapshot-target">> => Target,
       <<"process-compute-on-schedule">> => false, <<"process-workers">> => false,
       <<"spawn-worker">> => false, <<"process-worker-spawn">> => false,
       <<"await-inprogress">> => false }.

executions() ->
    lists:sum([ N || {slot_execution, _, N, _} <- hb_phase_timer:read() ]).

compute(Process, Slot, Opts) ->
    {ok, _} = hb_ao:resolve(Process, #{ <<"path">> => <<"compute">>, <<"slot">> => Slot }, Opts).

%% 2026-11-16: the follower computed its replica one call per slot, and a
%% call resumes from the newest VM snapshot, which with interval snapshots
%% alone was up to 1,000 slots back: 0.07 slots/s. With the target slot
%% snapshotted every slot executes once, slot by slot or in a batch.
replica_slot_executes_once_test_() ->
    {timeout, 120, fun replica_slot_executes_once/0}.
replica_slot_executes_once() ->
    application:ensure_all_started(hb),
    Slots = 8,
    Run =
        fun(Target) ->
            Opts = replica_like_opts(Target),
            Process = counting_sender(Opts),
            [ hb_process_test_vectors:schedule_test_message(Process, <<"go">>, #{}, Opts)
            || _ <- lists:seq(1, Slots) ],
            Before = executions(),
            [ compute(Process, N, Opts) || N <- lists:seq(0, Slots - 1) ],
            executions() - Before
        end,
    ?assertEqual(Slots, Run(true)),
    % Without it, each call replays the slots before it again (29 executions
    % for 8 slots here; slot 0 is a checkpoint).
    ?assert(Run(false) > 3 * Slots).

%% One call computes a batch, and each slot's outbox is read back from its
%% stored results, as the follower indexes it.
batch_outboxes_read_from_stored_results_test_() ->
    {timeout, 120, fun batch_outboxes_read_from_stored_results/0}.
batch_outboxes_read_from_stored_results() ->
    application:ensure_all_started(hb),
    Opts = replica_like_opts(true),
    Process = counting_sender(Opts),
    ProcID = lib_process:process_id(Process, #{}, Opts),
    [ hb_process_test_vectors:schedule_test_message(Process, <<"go">>, #{}, Opts)
    || _ <- lists:seq(1, 6) ],
    Before = executions(),
    compute(Process, 5, Opts),
    ?assertEqual(6, executions() - Before),
    lists:foreach(
        fun(N) ->
            [Entry] = maps:values(outbox(results(ProcID, N, Opts), Opts)),
            ?assertEqual(<<"ping-", (integer_to_binary(N + 1))/binary>>,
                hb_maps:get(<<"data">>, Entry, undefined, Opts))
        end,
        lists:seq(0, 5)),
    % The next batch resumes from the last one's snapshot.
    [ hb_process_test_vectors:schedule_test_message(Process, <<"go">>, #{}, Opts)
    || _ <- lists:seq(1, 3) ],
    compute(Process, 8, Opts),
    ?assertEqual(9, executions() - Before).

%% Paralith, 2026-12-14..18: the node had once computed VBK2 and shipped its
%% checkpoints at slots 0, 2 and 3 to the cold tier. The follower's replica,
%% empty after every reset, asked for slot 499, found no state of its own,
%% and `dev_process' put the node's slot-3 checkpoint back and computed on
%% from it: slots 0..3 never computed in the replica, their results never
%% stored, and every pass failed reading slot 0's (`results/3', badmatch
%% not_found). A replica computes every slot from its own states: never from
%% a checkpoint the node, or a peer, shipped.
replica_never_starts_from_a_shipped_checkpoint_test_() ->
    {timeout, 120, fun replica_never_starts_from_a_shipped_checkpoint/0}.
replica_never_starts_from_a_shipped_checkpoint() ->
    application:ensure_all_started(hb),
    Dir = "/tmp/hb-follower-cold-" ++ integer_to_list(erlang:unique_integer([positive])),
    Opts = (replica_like_opts(true))#{
        <<"process-hot-cache-slots">> => 0,
        <<"cold-tier">> => #{
            <<"path">> => list_to_binary(Dir ++ "/share/me"),
            <<"checkpoint-every-seconds">> => 0,
            <<"prune-local-slots">> => false,
            <<"hot-slots">> => 1000000,
            <<"hot-slots-floor">> => 1000000,
            <<"io-timeout-ms">> => 2000,
            <<"arweave-gateway">> => false } },
    Process = counting_sender(Opts),
    ProcID = lib_process:process_id(Process, #{}, Opts),
    [ hb_process_test_vectors:schedule_test_message(Process, <<"go">>, #{}, Opts)
    || _ <- lists:seq(1, 6) ],
    % The node computes the process to slot 3 and ships its checkpoint.
    compute(Process, 3, Opts),
    ok = lib_process_cache:await_checkpoint(ProcID),
    _ = hb_store_cold:tick(Opts),
    ?assertMatch({ok, S} when S > 0,
        hb_store_cold:checkpoint_below(ProcID, 5, Opts#{ <<"store">> => [hb_test_utils:test_store(hb_store_lmdb)] })),
    % A replica of it: the node's store is what it verified, its own computed
    % store is empty.
    Node = maps:get(<<"store">>, Opts),
    ROpts = lib_bridge_replica:execution_opts(Opts, Node, hb_test_utils:test_store(hb_store_lmdb)),
    compute(Process, 5, ROpts),
    lists:foreach(
        fun(N) ->
            [Entry] = maps:values(outbox(results(ProcID, N, ROpts), ROpts)),
            ?assertEqual(<<"ping-", (integer_to_binary(N + 1))/binary>>,
                hb_maps:get(<<"data">>, Entry, undefined, ROpts))
        end,
        lists:seq(0, 5)).

%% The deliverer is told to post again when the follower should have indexed
%% the slot, at its measured rate, between `poll-ms' and ten minutes; told
%% nothing without a rate or for a slot already indexed.
retry_after_follows_progress_test() ->
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertEqual(undefined, retry_after(P, 50, #{})),
    F = progress(#{ p => P, indexed => 100, progress => {now_ms() - 10000, 0, undefined} }),
    {100, Rate} = progress_of(P),
    ?assert(Rate > 9 andalso Rate =< 10),
    % 100 slots ahead at ~10 slots/s.
    Ahead = retry_after(P, 200, #{}),
    ?assert(Ahead >= 10 andalso Ahead =< 12),
    ?assertEqual(5, retry_after(P, 101, #{})),
    ?assertEqual(600, retry_after(P, 1000000, #{})),
    ?assertEqual(undefined, retry_after(P, 100, #{})),
    ?assertEqual(undefined, retry_after(P, 3, #{})),
    % The rate is smoothed over batches.
    timer:sleep(5),
    _ = progress(F#{ indexed := 100 }),
    {100, Slower} = progress_of(P),
    ?assert(Slower < Rate).

%% A push refused for a slot not yet indexed tells the follower once per
%% higher slot, not once per refusal: 800 refusals while the follower is busy
%% in a pass left 800 `{wanted, Slot}' in its mailbox (CAPACITY_LOG_1118,
%% breakpoint 15). A new follower for the process is told again.
wanted_is_sent_once_per_higher_slot_test() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    Opts = #{ <<"store">> => [Store] },
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    S = hb_util:human_id(crypto:strong_rand_bytes(32)),
    % A verified peer, reached somewhere: a scheduler nobody can locate is
    % never followed (`stranger_input_waits_test').
    Opts2 = Opts#{ <<"scheduler-admission">> => #{ <<"peers">> => [#{ <<"address">> => S,
        <<"policy">> => <<"verified">>, <<"location">> => <<"http://127.0.0.1:1">> }] } },
    Busy = fun() -> receive stop -> ok end end,
    Follower = hb_name:singleton({?MODULE, P}, Busy),
    Refuse = fun(Slot) ->
        Stamps = #{ <<"admit-process">> => P, <<"admit-slot">> => Slot,
            <<"admit-outbox-key">> => <<"1">>, <<"admit-entry">> => <<"e">> },
        ?assertThrow({refused, 503, _}, check(S, Stamps, #{}, P, Opts2))
    end,
    lists:foreach(fun(N) -> Refuse(5 + N rem 3) end, lists:seq(1, 800)),
    {message_queue_len, Queued} = erlang:process_info(Follower, message_queue_len),
    ?assert(Queued < 10),
    {messages, Msgs} = erlang:process_info(Follower, messages),
    ?assert(lists:member({wanted, 7}, Msgs)),
    Refuse(9),
    {messages, Msgs2} = erlang:process_info(Follower, messages),
    ?assertEqual({wanted, 9}, lists:last(Msgs2)),
    Follower ! stop,
    hb_name:unregister({?MODULE, P}),
    Next = hb_name:singleton({?MODULE, P}, Busy),
    Refuse(9),
    {messages, Fresh} = erlang:process_info(Next, messages),
    ?assertEqual([{wanted, 9}], Fresh),
    Next ! stop.

%% Windows the index has passed are dropped.
windows_pruned_test() ->
    F = #{ windows => [#{ id => <<"a">>, from => 0, to => 4, ids => [] },
                       #{ id => <<"b">>, from => 5, to => 9, ids => [] }], indexed => 4 },
    ?assertEqual([<<"b">>], [ maps:get(id, W) || W <- maps:get(windows, prune(F)) ]).

%% A listing is whole the first time and every `?FULL_LISTING_EVERY'-th
%% time, and otherwise starts `?RELIST_BLOCKS' below the highest block held.
listing_floor_test() ->
    ?assertEqual(undefined, floor_height(#{})),
    Held = listed(#{ windows => [#{ id => <<"a">>, from => 0, to => 1, ids => [],
        height => 1000 }] }),
    ?assertEqual(1000, maps:get(top_height, Held)),
    ?assertEqual(1000 - ?RELIST_BLOCKS, floor_height(Held)),
    % Pruned windows leave the highest block as it was.
    Pruned = listed(Held#{ windows := [] }),
    ?assertEqual(1000, maps:get(top_height, Pruned)),
    ?assertEqual(undefined,
        floor_height(Pruned#{ listings := ?FULL_LISTING_EVERY })).

%%% Lagging gateways ----------------------------------------------------------

%% 2026-11-17: arweave.net had not unbundled a Turbo bundle 30 minutes after
%% ardrive.net had, and answered its listing empty; the follower took that as
%% "nothing archived" and every push of the followed process waited on it.
%% A gateway that lists nothing wanted, or 404s a listed window's data, hands
%% the read to the next, and is not backed off for it.
empty_gateway_falls_through_test_() ->
    {timeout, 30, fun empty_gateway_falls_through/0}.
empty_gateway_falls_through() ->
    Win = {WindowID, Edge, _, [AssignmentID]} = archive_window(0, 0, 98),
    {EmptyURL, EmptyPid} = stub_gateway(empty, archive_gateway([], []), self()),
    {FullURL, FullPid} = stub_gateway(full, archive_gateway([Edge], [Win]), self()),
    F = archive_state(<<EmptyURL/binary, ",", FullURL/binary>>),
    Now = now_ms(),
    F1 = with_windows(F, Now),
    ?assertEqual(2, hits(empty)),
    ?assertEqual(3, hits(full)),
    ?assertMatch([#{ id := WindowID, via := FullURL }], maps:get(windows, F1)),
    ?assertEqual(ok, archived(0, AssignmentID, F1)),
    ?assertEqual([0, 0], [ B || #{ backoff := B } <- maps:get(gateways, F1) ]),
    ?assertEqual(Now + ?DEFAULT_ARCHIVE_POLL_MS, maps:get(archive_at, F1)),
    stop_stubs([EmptyPid, FullPid]),
    % Listed, but its data not found: the same.
    {ListsURL, ListsPid} = stub_gateway(lists, archive_gateway([Edge], []), self()),
    {FullURL2, FullPid2} = stub_gateway(full2, archive_gateway([Edge], [Win]), self()),
    F2 = with_windows(archive_state(<<ListsURL/binary, ",", FullURL2/binary>>), now_ms()),
    ?assertEqual(3, hits(lists)),
    ?assertEqual(3, hits(full2)),
    ?assertMatch([#{ id := WindowID, via := FullURL2 }], maps:get(windows, F2)),
    ?assertEqual(ok, archived(0, AssignmentID, F2)),
    ?assertEqual([0, 0], [ B || #{ backoff := B } <- maps:get(gateways, F2) ]),
    stop_stubs([ListsPid, FullPid2]).

%% Every gateway answers empty: the slot is not archived, and waits; nobody
%% is backed off and the next read is a whole poll away.
all_gateways_empty_waits_test_() ->
    {timeout, 30, fun all_gateways_empty_waits/0}.
all_gateways_empty_waits() ->
    {AURL, APid} = stub_gateway(a, archive_gateway([], []), self()),
    {BURL, BPid} = stub_gateway(b, archive_gateway([], []), self()),
    Now = now_ms(),
    F1 = with_windows(archive_state(<<AURL/binary, ",", BURL/binary>>), Now),
    ?assertEqual(2, hits(a)),
    ?assertEqual(2, hits(b)),
    ?assertEqual([], maps:get(windows, F1)),
    ?assertEqual(not_yet, archived(0, <<"a">>, F1)),
    ?assertEqual([0, 0], [ B || #{ backoff := B } <- maps:get(gateways, F1) ]),
    ?assertEqual(Now + ?DEFAULT_ARCHIVE_POLL_MS, maps:get(archive_at, F1)),
    stop_stubs([APid, BPid]).

%% The second gateway is believed no more than the first: a window it serves
%% over the slot that holds another assignment is a fork, refused.
fallback_window_is_verified_test_() ->
    {timeout, 30, fun fallback_window_is_verified/0}.
fallback_window_is_verified() ->
    Other = {OtherID, Edge, _, [OtherAssignment]} = archive_window(0, 0, 98),
    {EmptyURL, EmptyPid} = stub_gateway(empty, archive_gateway([], []), self()),
    {LiarURL, LiarPid} = stub_gateway(liar, archive_gateway([Edge], [Other]), self()),
    F1 = with_windows(archive_state(<<EmptyURL/binary, ",", LiarURL/binary>>), now_ms()),
    ?assertEqual(2, hits(empty)),
    ?assertEqual(3, hits(liar)),
    Ours = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertNotEqual(OtherAssignment, Ours),
    ?assertEqual({fork, [OtherID]}, archived(0, Ours, F1)),
    stop_stubs([EmptyPid, LiarPid]).

%%% Format 2 windows -----------------------------------------------------------

%% A GraphQL edge for a signed archive item, from its own tags.
item_edge(Item, Height) ->
    ID = hb_util:human_id(Item#tx.id),
    #{ <<"cursor">> => ID, <<"node">> => #{ <<"id">> => ID,
        <<"tags">> => [ #{ <<"name">> => N, <<"value">> => V } || {N, V} <- Item#tx.tags ],
        <<"block">> => #{ <<"height">> => Height } } }.

%% Slots `Slots' of a fresh process written as the scheduler stores them:
%% the process and each slot's assignment ID.
written_process(Slots, Opts) ->
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    IDs =
        [ begin
            Body = hb_message:commit(#{ <<"data">> => integer_to_binary(S) },
                Opts, <<"ans104@1.0">>),
            A = hb_message:commit(#{ <<"process">> => P, <<"slot">> => S,
                <<"body">> => Body, <<"type">> => <<"Assignment">>,
                <<"variant">> => <<"ao.N.1">> }, Opts, <<"ans104@1.0">>),
            ok = dev_scheduler_cache:write(P, A, Opts),
            hb_util:human_id(hb_message:id(A, signed, Opts))
          end
        || S <- Slots ],
    ok = dev_scheduler_cache:flush(Opts),
    {P, IDs}.

%% A slot no window of S covers (S archived its range under another key, or
%% no gateway lists it) is vouched for by the lowest format 2 window above it,
%% as the slots inside that window are. A format 1 window above vouches for
%% nothing: it holds its own slots' assignments, not a chain.
uncovered_slot_vouched_from_above_test() ->
    IDs = [ hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(0, 29) ],
    Id = fun(S) -> lists:nth(S + 1, IDs) end,
    At = fun(Held) -> fun(S) when S =< Held -> Id(S); (_) -> not_held end end,
    W = fun(From, To) ->
        #{ id => integer_to_binary(From), from => From, to => To, last => Id(To) }
    end,
    F = #{ windows => [W(0, 9), W(25, 29), W(20, 24)] },
    ?assertEqual(ok, archived(15, At(29), F)),
    ?assertEqual(not_yet, archived(15, At(23), F)),
    ?assertMatch({fork, [<<"20">>]},
        archived(15, fun(24) -> <<"forged">>; (S) -> Id(S) end, F)),
    ?assertEqual(not_yet, archived(30, At(29), F)),
    Legacy = #{ windows => [W(0, 9), #{ id => <<"l">>, from => 20, to => 29, ids => IDs }] },
    ?assertEqual(not_yet, archived(15, At(29), Legacy)).

%% The replica verifies on to the window that vouches for the next slot to
%% index, however far past `?AHEAD_SLOTS' it is: short of its last slot that
%% window never agrees, and the follower waited on it for ever. A covered
%% slot, or one no window vouches for yet, keeps the cap.
replica_verifies_to_the_vouching_window_test() ->
    W = fun(From, To) -> #{ id => integer_to_binary(From), from => From, to => To, last => <<"x">> } end,
    Gap = [W(0, 236), W(13311, 13312), W(11622, 13310)],
    ?assertEqual(13310, verify_to(236, Gap)),
    ?assertEqual(13310, verify_to(5000, Gap)),
    ?assertEqual(13311 + ?AHEAD_SLOTS, verify_to(13311, Gap)),
    ?assertEqual(100 + ?AHEAD_SLOTS, verify_to(100, Gap)),
    ?assertEqual(13312 + ?AHEAD_SLOTS, verify_to(13312, Gap)),
    ?assertEqual(236 + ?AHEAD_SLOTS,
        verify_to(236, [W(0, 236), #{ id => <<"l">>, from => 11622, to => 13310, ids => [] }])),
    ?assertEqual(236 + ?AHEAD_SLOTS, verify_to(236, [W(0, 236), W(300, 400)])).

%% @doc A format 2 window, full or fingerprint, as the uploader signs it: read
%% from its listing's tags alone (the gateway is never asked for its data)
%% and verified against the replica's assignment at its last slot, which
%% commits to the slots before it. Another assignment there is a fork; a last
%% slot the replica does not hold yet waits. A format 1 window of real signed
%% assignments, read whole, verifies beside it.
format2_windows_verify_from_tags_test_() ->
    {timeout, 60, fun format2_windows_verify_from_tags/0}.
format2_windows_verify_from_tags() ->
    Opts = #{ <<"store">> => [hb_test_utils:test_store()], <<"priv-wallet">> => hb:wallet() },
    {P, IDs} = written_process(lists:seq(0, 11), Opts),
    Item = fun(From, To, Mode) ->
        {2, To, Bytes} = dev_scheduler_uploader:prepare_window(P, From, To, Mode,
            8 * 1024 * 1024, Opts),
        I = ar_bundles:deserialize_item_wrapper(Bytes),
        true = ar_bundles:verify_item(I),
        I
    end,
    Full = Item(0, 3, full),
    Fingerprint = Item(4, 7, fingerprint),
    % Format 1: the assignments themselves, bundled uncompressed.
    Legacy = [ begin {ok, A} = dev_scheduler_cache:read(P, S, Opts),
                     dev_scheduler_uploader_item(A, Opts) end || S <- lists:seq(8, 11) ],
    {undefined, LegacyData} = ar_bundles:serialize_bundle(list, Legacy, false),
    LegacyID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Edges = [item_edge(Full, 98), item_edge(Fingerprint, 98), edge(LegacyID, 8, 11, 98)],
    Raw = <<"/raw/", LegacyID/binary>>,
    Route =
        fun('GET', <<"/height">>) -> {200, [], <<"100">>};
           ('POST', <<"/graphql">>) -> {200, [], edges_body(Edges)};
           ('GET', Path) when Path =:= Raw -> {200, [], LegacyData};
           (_, _) -> {404, [], <<>>}
        end,
    {URL, Pid} = stub_gateway(gw, Route, self()),
    F = (archive_state([URL]))#{ p => P },
    F1 = with_windows(F, now_ms()),
    % height, graphql, and the format 1 window's data: nothing else.
    ?assertEqual(3, hits(gw)),
    ?assertEqual(3, length(maps:get(windows, F1))),
    At = fun(Held) -> fun(S) when S =< Held -> lists:nth(S + 1, IDs); (_) -> not_held end end,
    [ ?assertEqual(ok, archived(N, At(11), F1)) || N <- lists:seq(0, 11) ],
    % The replica holds slot 5 but not 7: slots 4-7 wait, the rest pass.
    ?assertEqual(not_yet, archived(5, At(5), F1)),
    ?assertEqual(ok, archived(2, At(5), F1)),
    % S served another assignment at a window's last slot: a fork, also for
    % the slots before it, in either data mode.
    Forged = fun(Slot) -> fun(S) when S =:= Slot -> <<"forged">>; (S) -> (At(11))(S) end end,
    ?assertMatch({fork, [_]}, archived(1, Forged(3), F1)),
    ?assertMatch({fork, [_]}, archived(4, Forged(7), F1)),
    ?assertMatch({fork, [_]}, archived(9, Forged(9), F1)),
    stop_stubs([Pid]).

%% The item the uploader archives for a message (`dev_scheduler_uploader').
dev_scheduler_uploader_item(Msg, Opts) ->
    hb_message:convert(
        hb_message:with_commitments(#{ <<"commitment-device">> => <<"ans104@1.0">> }, Msg, Opts),
        <<"ans104@1.0">>, <<"structured@1.0">>, Opts).

%% @doc A window in a format this build does not know is never a window: the
%% slots it covers wait (fail closed), and it is never fetched.
unknown_format_fails_closed_test_() ->
    {timeout, 30, fun unknown_format_fails_closed/0}.
unknown_format_fails_closed() ->
    ID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    #{ <<"node">> := Node = #{ <<"tags">> := Tags } } = Edge = edge(ID, 0, 3, 98),
    Future = Edge#{ <<"node">> => Node#{ <<"tags">> =>
        [#{ <<"name">> => <<"Archive-Format">>, <<"value">> => <<"3">> } | Tags] } },
    {URL, Pid} = stub_gateway(future, archive_gateway([Future], []), self()),
    F1 = with_windows(archive_state([URL]), now_ms()),
    ?assertEqual(2, hits(future)),
    ?assertEqual([], maps:get(windows, F1)),
    ?assertEqual(not_yet, archived(1, <<"a">>, F1)),
    stop_stubs([Pid]).
