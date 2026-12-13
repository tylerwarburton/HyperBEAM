%%% @doc Durable, exactly-once delivery of every computed slot's outbox.
%%%
%%% Only the node that schedules a process delivers its outbox (`delivers/2'):
%%% a node holding an identity the process names as its scheduler, with a
%%% durable (LMDB) delivery store. That is a fact of the process definition and
%%% the node's keys, true from the first instant after a restart, whatever has
%%% or has not started yet. There the process worker stores each slot's outbox,
%%% unlowered, as the slot's `o' row (`lib_process_cache'), in the same batch
%%% as the slot's state, and casts the slot to the process's deliverer: one
%%% Erlang process per source process, registered as `{delivery, ProcID}'.
%%% Nobody else ever turns an outbox entry into a signed message. One rule
%%% makes it exactly-once:
%%%
%%%   An entry is signed once, its signed message is written to the slot's
%%%   `q' row, and the store is committed BEFORE the first POST. Every later
%%%   attempt -- a retry, the deliverer after a crash, the node after a
%%%   restart -- posts the same signed message again.
%%%
%%% Signatures are randomized, so a second signature of the same entry would
%%% be a second message to its target; the scheduler refuses a message it has
%%% already assigned with a 409 that carries its slot (`dev_scheduler_server'),
%%% so a repost of the same signed message is assigned at most once. An entry
%%% is finished only by:
%%%
%%%   - a 200 with an assignment, or a 409 `Message already scheduled.' -- each
%%%     with the integer slot it was given;
%%%   - a proven terminal: the target does not exist (a gateway said so), or
%%%     this node's own scheduler refused these exact bytes for good (400,
%%%     413).
%%%
%%% Anything else -- any other answer of a remote scheduler, a 404, a throttle,
%%% a timeout, a network error, an unreachable gateway, a signing, lookup or
%%% post that crashed -- is retried, backing off from 1 s to 10 min, with no
%%% cap on attempts: an entry is never given up. A 503 with a `retry-after'
%%% (a door verifying the sender, `dev_scheduler_admission') is retried that
%%% many seconds later instead, within the same bounds. A 307 or a 422 says the
%%% message was not assigned, so the entry is signed again (for the new
%%% location, or as `ans104@1.0') like a new one, and the target remembers it:
%%% its later entries are signed that way from the start.
%%%
%%% Entries are independent. Each has its own backoff; a target has at most
%%% `?TARGET_INFLIGHT' posts in flight; nothing waits behind an entry that
%%% fails. The contracts this node runs take their messages in any order (the
%%% token's transfer streams and mint watermark, the vault's payout window),
%%% as they did when clients pushed concurrently.
%%%
%%% Each step signs what it is about to post (and up to `?SIGN_AHEAD' more of
%%% the same target's entries), writes those `q' rows and the `x' rows of the
%%% slots finished since the last commit, deletes the `o' and `q' rows of the
%%% slots whose `x' is written, and commits all of it in one LMDB transaction
%%% -- the one forced commit there is -- then posts. A step that signed
%%% nothing commits nothing: its `x' rows ride the store's periodic flush.
%%%
%%%   pstate/<proc>/o/<slot>   the outbox (`lib_process_cache')
%%%   pstate/<proc>/q/<slot>   #{ Key => {signed, Target, Codec, Location, Msg} }
%%%   pstate/<proc>/x/<slot>   #{ Key => Receipt }: the slot is delivered
%%%
%%% A crash before that commit leaves `o' (or `q') beside an `x', or neither
%%% `x' nor the deletes: the slot is skipped or posted again with the same
%%% bytes, and retention deletes leftovers. Nothing ever deletes `o' or `q'
%%% without its `x'.
%%%
%%% The deliverer holds references, not messages: per entry its target and
%%% whether it is signed. Outbox entries and signed bytes are read from the
%%% rows when a step needs them. If anything in it fails, it starts again from
%%% the rows, backing off.
%%%
%%% A slot is owed from the moment its `o' row is written; the `{ready, Slot}'
%%% cast only wakes the deliverer early. A running deliverer reads its pending
%%% rows again every `delivery-rescan-ms' (default 30 s) and loads any slot it
%%% does not hold, and kills any post or lookup helper older than
%%% `delivery-helper-timeout-ms' (default 5 min), which backs that entry off
%%% and posts it again with the same bytes. So neither a cast that never
%%% arrived nor a POST that never answered holds a slot back for longer than
%%% one of those periods (2026-11-14: the L1 ledger's deliverer, up since a
%%% restart, never delivered slot 16 until it was killed by hand).
%%%
%%% The `o' row is written at the start of the slot's store and the cast is
%%% sent at its end, so a rescan routinely reads a slot whose cast is still on
%%% its way and loads it a few milliseconds early. That is not a lost cast,
%%% and only a lost one is reported: a slot a rescan loads is reported
%%% (`delivery_rescan_found') at the next rescan if no `{ready, Slot}' for it
%%% arrived in between -- a slot that really waited for the rescan.
%%% (2026-11-16: each of the 23 slots reported on three nodes was finishing
%%% its store within 92 ms of the rescan, and was posted 11-109 ms after it.)
%%%
%%% That rescan lives in the deliverer's own loop, so it cannot rescue a
%%% deliverer that never gets back to it: one stopped in a call that never
%%% answers -- in its start, or inside a step -- still holds the name, and
%%% every later cast and push queues at it. So each delivery store has a
%%% watchdog, independent of every deliverer, and one invariant:
%%%
%%%   Every `delivery-rescan-ms' the watchdog reads the owed rows. A process
%%%   owed a slot has a registered deliverer that has beaten within
%%%   `delivery-stall-ms' (default twice the rescan), or the watchdog kills
%%%   the one it has and starts another.
%%%
%%% A deliverer beats when it registers and at the end of every step, and a
%%% healthy one steps at least once per rescan. Killing one anywhere is safe:
%%% it is what a crash does, and the next one starts from the rows. A
%%% deliverer that fails in its loop waits at most one rescan before starting
%%% again, beating first, so a crash loop is retried, never parked for ten
%%% minutes (2026-11-16: the fast ledger's slots 4522-4544 owed for 15
%%% minutes, `pending_entries' 0 throughout, all delivered within a second of
%%% a restart).
%%%
%%% A deliverer serves the delivery store it was started with, and the name
%%% `{delivery, ProcID}' is the node's: so a computation with no delivery
%%% store of its own -- a bridge replica, computing in its isolated stores
%%% (`lib_bridge_replica:execution_opts/3' sets `process-delivery' false) --
%%% keeps no `o' row, and never notifies or starts a deliverer. And the
%%% watchdog replaces a registered deliverer that serves another store than
%%% its own, as it replaces one that stopped beating (2026-11-18: a replica
%%% computing the L1 ledger started its deliverer on the replica's store; it
%%% beat, read no owed rows, and held the name for 12 hours with 480 of the
%%% node's slots owed).
-module(lib_process_delivery).
-export([notify/3, ensure/2, await_delivered/3, sweep/1]).
-export([pending/1, pending/2, pending_keys/3]).
-export([delivers/2, delivers/3, metrics/0]).
-export([read_target/2, recently_missing/2, remember_missing/2, proven_missing/2]).
-export([augment_message/3, apply_security/4, normalize_message/2, origin/3]).
-export([remote_schedule_result/3, find_type/2, parse_redirect/2]).
-export([classify/3, is_scheduler/2, sign_opts/2]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%% Outbox targets that recently failed to resolve, e.g. wallet addresses. A
%% target the node does not hold is looked up in the gateway; this cache saves
%% repeating that round trip. One rule: the cache only ever saves the remote
%% lookup of an id the gateway said does not exist. Only IDs and only a
%% definitive `{error, not_found}' are remembered; a remembered target is still
%% read from the local stores; and each target is looked up remotely again
%% once its entry is `push-missing-target-ttl' seconds old (0 disables). At
%% most `?MISSING_TARGETS_MAX' entries: when full, expired ones are swept, and
%% if none have expired a new miss is not remembered.
-define(MISSING_TARGETS, dev_push_missing_targets).
-define(MISSING_TARGETS_MAX, 100000).
%% The targets being read right now, node-wide (`shared_read/3').
-define(READING, lib_process_delivery_reading).
-define(DEFAULT_MISSING_TARGET_TTL, 3600).
%% Soft misses (`confirm_miss/3'): first miss times, until a second proves it.
-define(SOFT_MISSES, dev_push_soft_misses).
%% How long after a first miss a second must come to prove it.
-define(DEFAULT_MISS_CONFIRM_MS, 600000).
%% How long one trusted peer is given to say a target is a proven miss.
-define(PEER_MISS_TIMEOUT_MS, 2000).

%% Who is waiting for which slot to be delivered: `{{ProcID, Slot, Ref}, Pid}'.
-define(WAITERS, lib_process_delivery_waiters).
%% Whether this node schedules a process: `{{ProcID, Address}, boolean()}'.
-define(SCHEDULES, lib_process_delivery_schedules).
%% How long a "this node does not schedule it" answer stands (`schedules/3`).
-define(SCHEDULES_FALSE_MS, 30000).
%% Each deliverer's backlog and last beat:
%% `{ProcID, Pid, Entries, OldestSince, BeatMs}'.
-define(BACKLOG, lib_process_delivery_backlog).
%% The store each deliverer serves: `{ProcID, Pid, StoreName}'.
-define(SERVES, lib_process_delivery_serves).
%% Each watchdog's last reading of the rows:
%% `{Name, OverdueProcesses, OldestOwedSeconds}'.
-define(WATCH, lib_process_delivery_watch).

%% Posts in flight to one target, at most.
-define(TARGET_INFLIGHT, 8).
%% Gateway lookups in flight from one deliverer, at most.
-define(LOOKUPS, 4).
%% Targets a notice-only probe asks the gateway about in one query
%% (`probe_targets/2'), and how many of their peer reads run at once.
-define(PROBE_BATCH, 100).
-define(PEER_READS, 16).
%% How many more of a target's entries a step signs with the ones it posts.
-define(SIGN_AHEAD, 16).
%% How often a deliverer looks for waited-on slots left only with lookups.
-define(EARLY_WAKE_MS, 200).
%% How often a deliverer asks again to join a cross-node source and flush its window.
-define(CROSS_NODE_ASK_MS, 60000).

-define(FIRST_BACKOFF_MS, 1000).
-define(MAX_BACKOFF_MS, 600000).

-define(DEFAULT_RESCAN_MS, 30000).
-define(DEFAULT_HELPER_TIMEOUT_MS, 300000).

%%% Public API.

%% @doc Whether this node delivers `ProcID''s outbox: it holds an identity
%% the process names as its scheduler, and a durable delivery store. A replica
%% or a bench node that computes the process never signs for it.
delivers(ProcID, Opts) -> delivers(ProcID, undefined, Opts).
delivers(ProcID, Process, Opts) ->
    store(Opts) =/= none andalso schedules(hb_util:human_id(ProcID), Process, Opts).

%% Known once per process and node address when it is true: the definition
%% never changes. A false is asked again after `?SCHEDULES_FALSE_MS': the
%% keys a node schedules with can arrive after its first checks (paralith,
%% 2026-11-29: right after a restart the watchdog asked before the Ed25519
%% scheduling key was held, and a false kept forever stopped thirteen
%% processes' outboxes, every slot of theirs written with no `o' row).
schedules(ProcID, Process, Opts) ->
    ensure_table(?SCHEDULES, set),
    Key = {ProcID, hb_opts:address(Opts)},
    Now = erlang:monotonic_time(millisecond),
    case ets:lookup(?SCHEDULES, Key) of
        [{_, true}] -> true;
        [{_, {false, At}}] when Now - At < ?SCHEDULES_FALSE_MS -> false;
        _ ->
            case definition(ProcID, Process, Opts) of
                not_found -> false;
                Definition ->
                    Known = is_scheduler(Definition, Opts),
                    ets:insert(?SCHEDULES, {Key, case Known of true -> true; false -> {false, Now} end}),
                    Known
            end
    end.

definition(_ProcID, Process, _Opts) when is_map(Process) -> Process;
definition(ProcID, _, Opts) ->
    case hb_cache:read(ProcID, hb_store:scope(Opts, local)) of
        {ok, Process} -> Process;
        _ -> irreplaceable_definition(ProcID, Opts)
    end.

%% A definition the scheduler wrote lives in the irreplaceable store
%% (`dev_scheduler_cache:write_spawn/2'), which is not in the `local' scope.
%% Unread, a node that schedules a process said it did not deliver it, and
%% after a restart nothing posted that process's outbox (paralith,
%% 2026-11-29: six game shards' mints to their tokens stayed in `o' rows).
irreplaceable_definition(ProcID, Opts) ->
    case hb_store_irreplaceable:store(Opts) of
        undefined -> not_found;
        Irreplaceable ->
            case hb_cache:read(ProcID, Opts#{ <<"store">> => Irreplaceable }) of
                {ok, Process} -> Process;
                _ -> not_found
            end
    end.

%% The same test the scheduler device makes before it schedules a process
%% here (`dev_scheduler:is_local_scheduler/4').
is_scheduler(Process, Opts) -> held_schedulers(Process, with_scheduler_identity(Opts)) =/= [].

%% The schedulers the process names whose keys this node holds, in the order
%% it names them.
held_schedulers(Process, Opts) ->
    Location =
        hb_ao:get_first(
            [{Process, <<"scheduler">>}, {Process, <<"scheduler-location">>}],
            not_found,
            Opts#{ <<"hashpath">> => ignore }
        ),
    [ Scheduler
    || Scheduler <-
            case Location of
                L when is_list(L) -> L;
                B when is_binary(B) ->
                    binary:split(binary:replace(B, <<"\"">>, <<>>, [global]),
                        <<",">>, [global, trim_all]);
                _ -> []
            end,
        element(1, hb_opts:as(Scheduler, Opts)) == ok ].

%% @doc The options a push of the process is signed under
%% (`apply_security/4'): its own scheduler's key, the first it names that this
%% node holds, the key its assignments carry. That key signs whenever the
%% target names no key this node holds. A receiving door admits a
%% `from-process' only from a signer the sender's definition names as its
%% scheduler (`dev_scheduler_admission'), and the node's own key is that only
%% when the node schedules under it: with a scheduling key of its own
%% (`scheduler-key-type') every cross-node push went unadmitted.
sign_opts(Process, RawOpts) ->
    Opts = with_scheduler_identity(RawOpts),
    case held_schedulers(Process, Opts) of
        [Scheduler | _] ->
            {ok, SignOpts} = hb_opts:as(Scheduler, Opts),
            SignOpts;
        [] -> Opts
    end.

%% Which keys this node schedules and signs with is the node's, not whichever
%% caller's options a deliverer was started from: options built before the
%% server added its `scheduler' identity (paralith, 2026-11-29 22:24 on) left
%% thirteen deliverers judging their processes not their own and signing
%% their pushes with the node wallet, which every receiver refuses for a
%% process its scheduling key names. The key is read once from the node's
%% configured key file (`hb:scheduler_wallet/1') and added when missing.
with_scheduler_identity(Opts) ->
    Identities = hb_opts:get(identities, #{}, Opts),
    case is_map(Identities) andalso maps:is_key(<<"scheduler">>, Identities) of
        true -> Opts;
        false ->
            case node_scheduler_wallet(Opts) of
                undefined -> Opts;
                Wallet ->
                    Opts#{ <<"identities">> =>
                        (case is_map(Identities) of true -> Identities; false -> #{} end)#{
                            <<"scheduler">> => #{ <<"priv-wallet">> => Wallet } } }
            end
    end.

node_scheduler_wallet(Opts) ->
    Key = {?MODULE, scheduler_wallet,
        hb_opts:get(scheduler_key_type, undefined, Opts),
        hb_opts:get(scheduler_key_location, undefined, Opts)},
    case persistent_term:get(Key, unset) of
        unset ->
            Wallet = try hb:scheduler_wallet(Opts) catch _:_ -> undefined end,
            Wallet =/= undefined andalso persistent_term:put(Key, Wallet),
            Wallet;
        Wallet -> Wallet
    end.

%% @doc A slot of `ProcID' was stored with an outbox: hand it to the process's
%% deliverer, starting one when there is none. Never blocks the caller.
notify(ProcID, Slot, Opts) ->
    case store(Opts) == none orelse drop_ready(Opts)
            orelse hb_name:lookup({delivery, ProcID}) of
        true -> ok;
        Pid when is_pid(Pid) -> Pid ! {ready, Slot}, ok;
        _ ->
            ServerID = get(server_id),
            spawn(fun() ->
                put(server_id, ServerID),
                _ = ensure(ProcID, Opts)
            end),
            ok
    end.

%% @doc The deliverer of `ProcID', started if there is none. `{error, Reason}'
%% when this node does not deliver the process or cannot read it.
ensure(ProcID, Opts) ->
    watch(Opts),
    case store(Opts) =/= none andalso hb_name:lookup({delivery, ProcID}) of
        false -> {error, no_delivery_store};
        Pid when is_pid(Pid) -> {ok, Pid};
        _ ->
            Caller = self(),
            Ref = make_ref(),
            ServerID = get(server_id),
            {Pid, Mon} =
                spawn_monitor(fun() ->
                    put(server_id, ServerID),
                    init(ProcID, deliverer_opts(Opts), {Caller, Ref})
                end),
            receive
                {Ref, started} -> erlang:demonitor(Mon, [flush]), {ok, Pid};
                {Ref, {exists, Other}} when is_pid(Other) ->
                    erlang:demonitor(Mon, [flush]), {ok, Other};
                {Ref, {exists, _Gone}} ->
                    % The name was held by a deliverer that died before the
                    % lookup: it is free now.
                    erlang:demonitor(Mon, [flush]), ensure(ProcID, Opts);
                {Ref, {error, Reason}} -> erlang:demonitor(Mon, [flush]), {error, Reason};
                {'DOWN', Mon, process, Pid, Reason} -> {error, {deliverer_failed, Reason}}
            end
    end.

%% @doc Wait until slot `Slot' of `ProcID' is delivered and return its
%% receipts, or `{error, not_delivering}' when this node does not deliver the
%% process, or `{error, no_delivery_record}' when it holds neither the slot's
%% outbox nor its receipts. There is no deadline: the wait is the caller's,
%% and a caller that goes away (an HTTP client that disconnects) leaves at
%% most one registry row, deleted when the slot is delivered. Delivery itself
%% never depends on anybody waiting.
await_delivered(ProcID, Slot, Opts) ->
    case delivers(ProcID, Opts) of
        false -> {error, not_delivering};
        true ->
            ensure_table(?WAITERS, ordered_set),
            Ref = make_ref(),
            ets:insert(?WAITERS, {{ProcID, Slot, Ref}, self()}),
            try await_delivered(ProcID, Slot, Ref, store(Opts), Opts)
            after ets:delete(?WAITERS, {ProcID, Slot, Ref})
            end
    end.

await_delivered(ProcID, Slot, Ref, Store, Opts) ->
    case receipts(ProcID, Slot, Store, Opts) of
        {ok, Receipts} -> {ok, Receipts};
        not_found ->
            case has_row(ProcID, <<"o">>, Slot, Store, Opts) of
                false ->
                    % The deliverer may have finished it between the two reads.
                    case receipts(ProcID, Slot, Store, Opts) of
                        {ok, Receipts} -> {ok, Receipts};
                        not_found -> {error, no_delivery_record}
                    end;
                true ->
                    case ensure(ProcID, Opts) of
                        {ok, Pid} ->
                            Pid ! {ready, Slot},
                            Mon = erlang:monitor(process, Pid),
                            receive
                                {delivered, Ref, Receipts} ->
                                    erlang:demonitor(Mon, [flush]),
                                    {ok, Receipts};
                                {'DOWN', Mon, process, Pid, _} ->
                                    await_delivered(ProcID, Slot, Ref, Store, Opts)
                            end;
                        {error, {deliverer_failed, _}} ->
                            % A start that died (or was replaced): the slot
                            % is still owed, so wait for the next one.
                            receive after min(?FIRST_BACKOFF_MS, rescan_ms(Opts)) -> ok end,
                            await_delivered(ProcID, Slot, Ref, Store, Opts);
                        {error, Reason} -> {error, Reason}
                    end
            end
    end.

%% @doc Start a deliverer for every process with an outbox this node has not
%% delivered. Run once at boot: a slot stored before a restart is still owed.
sweep(Opts) ->
    watch(Opts),
    length([ ok || {P, _} <- pending(Opts), element(1, ensure(P, Opts)) == ok ]).

%% @doc Every process with an outbox this node has not delivered, with those
%% slots: `[{ProcID, Slots}]'.
pending(Opts) ->
    case store(Opts) of
        none -> [];
        Store ->
            Procs =
                case hb_store:list([Store], <<"pstate">>, Opts) of
                    {ok, Names} -> Names;
                    _ -> []
                end,
            [ {P, Slots}
            || P <- Procs,
               ?IS_ID(P),
               Slots <- [pending_slots(P, Store, Opts)],
               Slots =/= [] ]
    end.

%% @doc The slots of `ProcID' with an outbox that is not delivered yet.
pending(ProcID, Opts) ->
    case store(Opts) of
        none -> [];
        Store -> pending_slots(ProcID, Store, Opts)
    end.

%% @doc The keys of a slot's undelivered outbox that name a target.
pending_keys(ProcID, Slot, Opts) ->
    case store(Opts) of
        none -> [];
        Store ->
            case {receipts(ProcID, Slot, Store, Opts),
                    get_row(ProcID, <<"o">>, Slot, Store, Opts)} of
                {not_found, {ok, Row}} ->
                    [ Key
                    || {Key, Entry} <-
                           maps:to_list(lib_process_cache:outbox_entries(Row, Opts)),
                       entry_target(Entry) =/= undefined ];
                _ -> []
            end
    end.

%% @doc The node's delivery backlog, for the metrics endpoint: every
%% deliverer's pending entries and oldest pending slot, every process
%% worker's mailbox, and the waiter rows of both; and, from the watchdogs'
%% reading of the rows themselves -- whatever any deliverer holds -- the
%% processes owed a slot for longer than `delivery-stall-ms' and the age of
%% the oldest owed slot. Node-wide sums and maxima, read when asked; nothing
%% per process.
metrics() ->
    Now = erlang:monotonic_time(second),
    Backlog =
        [ Row || Row = {_, Pid, _, _, _} <- table_rows(?BACKLOG), is_process_alive(Pid) ],
    Watch = table_rows(?WATCH),
    Mailbox =
        lists:sum(
            [ case erlang:process_info(Pid, message_queue_len) of
                  {message_queue_len, N} -> N;
                  undefined -> 0
              end
            || {{process_worker, _}, Pid} <- hb_name:all(), is_pid(Pid) ]),
    [
        {hb_delivery_pending_entries, "Outbox entries not delivered yet.",
            lists:sum([ N || {_, _, N, _, _} <- Backlog ])},
        {hb_delivery_oldest_pending_seconds, "Age of the oldest undelivered slot.",
            lists:max([0 | [ Now - S || {_, _, _, S, _} <- Backlog, is_integer(S) ]])},
        {hb_delivery_overdue_processes,
            "Processes owed a slot for longer than delivery-stall-ms.",
            lists:sum([ N || {_, N, _} <- Watch ])},
        {hb_delivery_oldest_owed_seconds,
            "Age of the oldest owed slot, read from the rows.",
            lists:max([0 | [ S || {_, _, S} <- Watch ]])},
        {hb_worker_mailbox_len, "Messages queued at process workers.", Mailbox},
        {hb_worker_waiter_rows, "Requests waiting on a slot or a delivery.",
            table_size(dev_process_worker_waiters) + table_size(?WAITERS)}
    ].

table_rows(Name) -> try ets:tab2list(Name) catch error:badarg -> [] end.
table_size(Name) ->
    case ets:info(Name, size) of
        N when is_integer(N) -> N;
        _ -> 0
    end.

%%% The deliverer.

%% A deliverer is started from inside its process's worker, so it starts
%% from the worker's options: hand on the node's (`hb_persistent:outside_worker/1').
%%
%% And it runs under the node's scheduling identity, whatever those held: it
%% signs with it (`sign_opts/2'), and a target on this node judges the push
%% under the deliverer's own options, admitting a `from-process' only from a
%% signer they hold (`dev_scheduler_admission:policy/2'). Paralith,
%% 2026-11-30: two shards' workers lacked it, so their deliverers signed with
%% the scheduling key and posted without it, every push to a token here was
%% assigned with no `admit-*', and the token refused each withdrawal's mint.
deliverer_opts(Opts) ->
    (with_scheduler_identity(hb_persistent:outside_worker(Opts)))#{
        <<"await-inprogress">> => false,
        <<"hashpath">> => ignore,
        <<"spawn-worker">> => false
    }.

init(ProcID, Opts, {Caller, Ref}) ->
    process_flag(message_queue_data, off_heap),
    hb_phase_timer:set_process(ProcID),
    case hb_name:register({delivery, ProcID}) of
        error ->
            Caller ! {Ref, {exists, hb_name:lookup({delivery, ProcID})}};
        ok ->
            ensure_table(?SERVES, set),
            ets:insert(?SERVES, {ProcID, self(), store_name(store(Opts))}),
            beat(ProcID),
            crash_point(start, #{ opts => Opts }),
            case start_state(ProcID, Opts) of
                {ok, State} ->
                    Caller ! {Ref, started},
                    ?event(delivery, {deliverer_started, {process, ProcID}}),
                    run(State);
                {error, Reason} ->
                    hb_name:unregister({delivery, ProcID}),
                    ?event(delivery, {deliverer_refused, {process, ProcID}, {reason, Reason}}),
                    Caller ! {Ref, {error, Reason}}
            end
    end.

start_state(ProcID, Opts) ->
    case {store(Opts), hb_cache:read(ProcID, Opts)} of
        {none, _} -> {error, no_delivery_store};
        {Store, {ok, RawProcess}} ->
            Process = hb_cache:ensure_all_loaded(RawProcess, Opts),
            case delivers(ProcID, Process, Opts) of
                false -> {error, not_scheduler};
                true ->
                    {ok,
                        #{
                            proc_id => ProcID,
                            origin => origin(ProcID, Process, Opts),
                            sign_opts => sign_opts(Process, Opts),
                            opts => Opts,
                            store => Store
                        }}
            end;
        _ -> {error, process_not_found}
    end.

%% The working state, rebuilt from the rows whenever the deliverer (re)starts:
%%   slots     gb_tree Slot => #{ left, receipts, since }
%%   entries   {Slot, Key} => #{ target, q, delay }: q is `new', `signed' or
%%             `{resign, Codec, Location}'; delay its last backoff
%%   queues    Target => queue of {Slot, Key} that are due, waiting for room
%%   inflight  Target => its posts in flight
%%   owed      Target => its entries not finished
%%   targets   Target => {process, P} | {looking, Delay} | {waiting, Delay}
%%             | missing, while it is owed anything
%%   hints     Target => {Codec, Location} it last asked to be signed with,
%%             kept while the deliverer runs
%%   helpers   Pid => {Monitor, {post, Slot, Key} | {lookup, Target}
%%             | {probe, [Target]}, StartedMs}
%%   lookups   targets waiting for one of the `?LOOKUPS' lookup places
%%   probes    notice-only targets waiting for the next batched probe
%%   probing   whether a probe is in flight (at most one)
%%   timers    gb_set of {DueMs, Slot, Key}: entries backing off
%%   touched   targets to move in the next step
%%   signed    Slot => #{ Key => Signed }: signed this step, not in `q' yet
%%   rows      {Kind, Slot} => row, read during one step only
%%   done      slots finished since the last write
%%   unpurged  slots whose `x' is written and `o'/`q' not yet deleted
%%   rescan_at when the rows are read again (`rescan/1')
%%   rescued   slots the last rescan loaded that no `{ready, Slot}' has woken
%%   active_at when the last message arrived: the idle time runs from it
fresh(State = #{ opts := Opts }) ->
    Now = now_ms(),
    State#{
        rescan_at => Now + rescan_ms(Opts),
        active_at => Now,
        slots => gb_trees:empty(),
        entries => #{},
        queues => #{},
        inflight => #{},
        owed => #{},
        targets => #{},
        hints => #{},
        helpers => #{},
        lookups => queue:new(),
        free_lookups => ?LOOKUPS,
        probes => queue:new(),
        probing => false,
        timers => gb_sets:empty(),
        touched => #{},
        signed => #{},
        rows => #{},
        done => [],
        unpurged => [],
        rescued => #{}
    }.

%% The deliverer, supervised by itself: whatever fails in its loop, it starts
%% again from the rows, after a backoff of at most one rescan, beating before
%% it waits. Helpers still running from before answer with pids it no longer
%% knows, and are ignored; an entry one of them was posting is posted again,
%% with the same bytes.
run(State = #{ proc_id := ProcID, opts := Opts }) ->
    try loop(step(load_pending(fresh(State))))
    catch Class:Reason:Stack ->
        Delay = min(rescan_ms(Opts), next_backoff(get(delivery_restart_backoff))),
        beat(ProcID),
        put(delivery_restart_backoff, Delay),
        ?event(warning, {deliverer_failed, {process, maps:get(proc_id, State)},
            {class, Class}, {reason, Reason}, {stack, {trace, Stack}}, {retry_ms, Delay}}),
        record(delivery_restart),
        receive after Delay -> ok end,
        run(State)
    end.

%% @doc The provenance stamps of the process, the same for every entry.
origin(ProcID, Process, Opts) ->
    #{
        <<"process">> => ProcID,
        <<"from-base">> => calculate_base_id(Process, Opts),
        <<"from-uncommitted">> =>
            lib_process:process_id(Process, #{ <<"commitments">> => <<"none">> }, Opts),
        <<"from-scheduler">> => hb_ao:get(<<"scheduler">>, Process, undefined, Opts),
        <<"from-authority">> => hb_ao:get(<<"authority">>, Process, undefined, Opts)
    }.

loop(State) ->
    erase(delivery_restart_backoff),
    receive
        Msg -> loop(early_wake(step(rescan(drain(handle(Msg, State#{ active_at := now_ms() }))))))
    after timeout(State) ->
        State2 = rescan(State),
        case idle(State2) andalso idle_left(State2) == 0 of
            true -> idle_exit(State2);
            false -> loop(early_wake(step(State2)))
        end
    end.

%% An entry's delivery never waits on another entry's, and neither does a push
%% of its slot: a caller waiting on a slot is answered as soon as every entry
%% left in it waits only on its target's lookup (a notice to a wallet, a target
%% a gateway cannot answer for yet). Those entries read `pending' in the answer
%% and are still delivered, or proven terminal, as before; the slot's `x' row
%% is written only then. Checked at most every `?EARLY_WAKE_MS', and only for
%% slots someone is waiting on.
early_wake(State = #{ proc_id := ProcID }) ->
    Now = now_ms(),
    case get(delivery_early_wake_at) of
        At when is_integer(At), Now - At < ?EARLY_WAKE_MS -> State;
        _ ->
            put(delivery_early_wake_at, Now),
            lists:foldl(fun(Slot, S) -> early_wake(Slot, S) end, State, waiting_slots(ProcID))
    end.

early_wake(Slot, State = #{ proc_id := ProcID, slots := Slots, entries := Entries, targets := Targets,
        opts := Opts }) ->
    case gb_trees:lookup(Slot, Slots) of
        {value, #{ receipts := Receipts, left := Left }} when Left > 0 ->
            Remaining = [ {Key, Target} || {{S, Key}, #{ target := Target }} <- maps:to_list(Entries), S =:= Slot ],
            % A target not asked about yet waits on its lookup too, unless this
            % node holds it: queued behind the deliverer's lookup places, it
            % has no entry in `targets' at all.
            LookingUp =
                fun({_, Target}) ->
                    case maps:get(Target, Targets, undefined) of
                        {looking, _} -> true;
                        {waiting, _} -> true;
                        undefined -> not held_locally(Target, Opts);
                        _ -> false
                    end
                end,
            case length(Remaining) == Left andalso lists:all(LookingUp, Remaining) of
                true ->
                    record(delivery_early_wake),
                    wake(ProcID, Slot, maps:merge(Receipts, maps:from_list(
                        [ {Key, #{ <<"target">> => Target, <<"status">> => <<"pending">>,
                                   <<"reason">> => <<"target_lookup">> }}
                        || {Key, Target} <- Remaining ]))),
                    State;
                false -> State
            end;
        _ -> State
    end.

%% Whether this node's local stores hold `Target' (a process it can deliver to
%% without asking a gateway), as `target_process/2' reads it first.
held_locally(Target, Opts) ->
    case hb_cache:read(Target, hb_store:scope(Opts, local)) of
        {ok, _} -> true;
        _ -> false
    end.

%% The slots of `ProcID' a caller is waiting on (`await_delivered/3').
waiting_slots(ProcID) ->
    case ets:whereis(?WAITERS) of
        undefined -> [];
        _ -> lists:usort(ets:select(?WAITERS, [{{{ProcID, '$1', '_'}, '_'}, [], ['$1']}]))
    end.

%% Now when a step left work behind, at the next backoff when entries wait on
%% one, after the idle time when nothing is owed -- and never later than the
%% next rescan.
timeout(#{ touched := Touched }) when map_size(Touched) > 0 -> 0;
timeout(State = #{ timers := Timers, rescan_at := RescanAt }) ->
    Work =
        case idle(State) of
            true -> idle_left(State);
            false ->
                case gb_sets:is_empty(Timers) of
                    true -> infinity;
                    false ->
                        {Due, _, _} = gb_sets:smallest(Timers),
                        max(0, Due - now_ms())
                end
        end,
    min(Work, max(0, RescanAt - now_ms())).

idle_left(#{ active_at := ActiveAt, opts := Opts }) ->
    MaxIdle = hb_util:int(hb_opts:get(process_worker_max_idle, 300_000, Opts)),
    max(0, ActiveAt + MaxIdle - now_ms()).

%% Read the pending rows again and load every slot not held yet, and kill
%% every helper past its deadline: its `DOWN' backs its entry off (a post) or
%% asks again later (a lookup), as for one that crashed. Posting again is
%% safe: the same signed bytes, answered 409 with their slot if they landed.
rescan(State = #{ rescan_at := RescanAt, opts := Opts, proc_id := ProcID }) ->
    Now = now_ms(),
    case Now >= RescanAt of
        false -> State;
        true ->
            Timeout =
                hb_util:int(hb_opts:get(<<"delivery-helper-timeout-ms">>,
                    ?DEFAULT_HELPER_TIMEOUT_MS, Opts)),
            maps:foreach(
                fun(Pid, {_Mon, What, Started}) when Now - Started >= Timeout ->
                        ?event(warning, {delivery_helper_expired, {process, ProcID},
                            {helper, What}, {age_ms, Now - Started}}),
                        record(delivery_helper_expired),
                        exit(Pid, kill);
                   (_, _) -> ok
                end,
                maps:get(helpers, State)),
            % The slots the last rescan loaded that no cast has woken since:
            % they waited for it.
            case maps:keys(maps:get(rescued, State)) of
                [] -> ok;
                Lost ->
                    ?event(warning, {delivery_rescan_found, {process, ProcID},
                        {slots, length(Lost)}, {first, lists:min(Lost)}}),
                    record(delivery_rescan_found)
            end,
            #{ slots := Slots, store := Store } = State,
            Unheld =
                [ S || S <- pending_slots(ProcID, Store, Opts),
                       not gb_trees:is_defined(S, Slots) ],
            lists:foldl(fun load_slot/2,
                State#{ rescan_at := Now + rescan_ms(Opts),
                        rescued := maps:from_list([ {S, true} || S <- Unheld ]) },
                Unheld)
    end.

rescan_ms(Opts) ->
    max(1, hb_util:int(hb_opts:get(<<"delivery-rescan-ms">>, ?DEFAULT_RESCAN_MS, Opts))).

%% Everything already queued is handled before the step, so one step -- one
%% commit -- covers all of it.
drain(State) ->
    receive Msg -> drain(handle(Msg, State))
    after 0 -> State
    end.

handle({ready, Slot}, State = #{ rescued := Rescued }) ->
    load_slot(Slot, State#{ rescued := maps:remove(Slot, Rescued) });
handle({posted, Pid, ID, Signing, Outcome}, State = #{ helpers := Helpers }) ->
    case maps:take(Pid, Helpers) of
        {{Mon, {post, Slot, Key}, Posted}, Rest} ->
            erlang:demonitor(Mon, [flush]),
            trace(Slot, Key, ID, Outcome, Posted, State),
            outcome(Slot, Key, ID, Signing, Outcome, landed(Slot, Key, State#{ helpers := Rest }));
        _ -> State
    end;
handle({probed, Pid, Results}, State = #{ helpers := Helpers }) ->
    case maps:take(Pid, Helpers) of
        {{Mon, {probe, _}, _}, Rest} ->
            erlang:demonitor(Mon, [flush]),
            probed(Results, State#{ helpers := Rest });
        _ -> State
    end;
handle({looked_up, Pid, Result}, State = #{ helpers := Helpers }) ->
    case maps:take(Pid, Helpers) of
        {{Mon, {lookup, Target}, _}, Rest} ->
            erlang:demonitor(Mon, [flush]),
            looked_up(Target, Result, State#{ helpers := Rest });
        _ -> State
    end;
handle({'DOWN', _Mon, process, Pid, Reason}, State = #{ helpers := Helpers, proc_id := ProcID }) ->
    case maps:take(Pid, Helpers) of
        {{_, {post, Slot, Key}, _}, Rest} ->
            % A post that crashed -- a failed read of its target, a store it
            % could not reach -- backs off that entry alone.
            ?event(warning, {delivery_post_crashed, {process, ProcID}, {slot, Slot},
                {key, Key}, {reason, Reason}}),
            record(delivery_post_crash),
            backoff(Slot, Key, landed(Slot, Key, State#{ helpers := Rest }));
        {{_, {lookup, Target}, _}, Rest} ->
            looked_up(Target, {error, {lookup_crashed, Reason}}, State#{ helpers := Rest });
        {{_, {probe, Probed}, _}, Rest} ->
            probed([{T, {error, {lookup_crashed, Reason}}} || T <- Probed], State#{ helpers := Rest });
        _ -> State
    end;
handle({lookup_retry, Target}, State = #{ targets := Targets }) ->
    case Targets of
        #{ Target := {waiting, Delay} } ->
            touch(Target, State#{ targets := Targets#{ Target := {retry, Delay} } });
        _ -> State
    end;
handle(_Other, State) ->
    State.

idle(#{ slots := Slots, helpers := Helpers }) ->
    gb_trees:is_empty(Slots) andalso map_size(Helpers) == 0.

%% Nothing pending and nothing in flight for the idle time: delete what
%% finished slots left, leave the name, and look once more. A slot cast to
%% the old name after it was left is in the store already (its `o' row is
%% written before the cast), so it is found here or by whoever registers next.
idle_exit(State = #{ proc_id := ProcID, store := Store, opts := Opts, unpurged := Unpurged }) ->
    Unpurged == [] orelse commit_store(State),
    hb_name:unregister({delivery, ProcID}),
    catch ets:delete(?BACKLOG, ProcID),
    case pending_slots(ProcID, Store, Opts) of
        [] -> ok;
        _ ->
            case hb_name:register({delivery, ProcID}) of
                ok -> beat(ProcID), run(State);
                error -> ok
            end
    end.

load_pending(State = #{ proc_id := ProcID, store := Store, opts := Opts }) ->
    lists:foldl(fun load_slot/2, State, pending_slots(ProcID, Store, Opts)).

%% A slot is loaded once. One whose rows cannot be read is looked at again
%% after a backoff; it holds back no other slot.
load_slot(Slot, State = #{ slots := Slots }) ->
    case gb_trees:is_defined(Slot, Slots) of
        true -> State;
        false ->
            try read_slot(Slot, State)
            catch Class:Reason ->
                ?event(warning, {delivery_slot_unreadable, {slot, Slot},
                    {class, Class}, {reason, Reason}}),
                erlang:send_after(?MAX_BACKOFF_MS, self(), {ready, Slot}),
                State
            end
    end.

%% Only references are kept: each entry's target, and whether `q' holds its
%% signed message already.
read_slot(Slot, State = #{ proc_id := ProcID, store := Store, opts := Opts }) ->
    case receipts(ProcID, Slot, Store, Opts) of
        {ok, _} ->
            % Delivered already: whatever `o' or `q' is left is a leftover.
            State#{ unpurged := [Slot | maps:get(unpurged, State)] };
        not_found ->
            case get_row(ProcID, <<"o">>, Slot, Store, Opts) of
                not_found -> State;
                {ok, Row} ->
                    Signed =
                        case get_row(ProcID, <<"q">>, Slot, Store, Opts) of
                            {ok, Q} -> Q;
                            not_found -> #{}
                        end,
                    add_slot(Slot, lib_process_cache:outbox_entries(Row, Opts), Signed, State)
            end
    end.

add_slot(Slot, Outbox, Signed, State = #{ slots := Slots, done := Done }) ->
    Keys = maps:keys(Outbox),
    % The slot's gas chain now has these entries in flight
    % (`lib_gas_chain:slot_loaded/4'; nothing when chains are off).
    lib_gas_chain:slot_loaded(maps:get(proc_id, State), Slot,
        length([K || K <- Keys, entry_target(maps:get(K, Outbox)) =/= undefined]),
        maps:get(opts, State)),
    State2 =
        State#{
            slots := gb_trees:insert(Slot,
                #{ left => length(Keys), receipts => #{}, since => erlang:monotonic_time(second) },
                Slots),
            % An outbox with no entries owes nothing: it is finished as it is.
            done := case Keys of [] -> [Slot | Done]; _ -> Done end
        },
    lists:foldl(
        fun(Key, Acc = #{ entries := Entries, owed := Owed }) ->
            case entry_target(maps:get(Key, Outbox)) of
                undefined ->
                    receipt(Slot, Key, #{ <<"status">> => <<"terminal">>,
                        <<"reason">> => <<"no_target">> }, Acc);
                Target ->
                    Q = case maps:get(Key, Signed, undefined) of
                            {signed, _, _, _, _} -> signed;
                            _ -> new
                        end,
                    enqueue(Slot, Key,
                        Acc#{
                            entries := Entries#{ {Slot, Key} => #{ target => Target, q => Q,
                                notice => notice(maps:get(Key, Outbox)) } },
                            owed := Owed#{ Target => maps:get(Target, Owed, 0) + 1 }
                        })
            end
        end,
        State2,
        Keys
    ).

entry_target(Msg) when is_map(Msg) ->
    case hb_maps:get(<<"target">>, Msg, undefined, #{}) of
        T when is_binary(T) ->
            case hb_committer:address(T) of
                {ok, Address} -> Address;
                error -> extract(target, T)
            end;
        _ -> undefined
    end;
entry_target(_) -> undefined.

%% @doc Give a message to push the ID of the process that it targets. A ledger
%% gives an account as the URI of its committer, and the address of an Arweave
%% committer is the ID of the process at that address.
process_target(Msg, Opts) when is_map(Msg) ->
    case hb_committer:address(hb_maps:get(<<"target">>, Msg, not_found, Opts)) of
        {ok, Address} -> Msg#{ <<"target">> => Address };
        error -> Msg
    end;
process_target(Msg, _Opts) ->
    Msg.

target_of(Slot, Key, #{ entries := Entries }) ->
    maps:get(target, maps:get({Slot, Key}, Entries)).

%% An entry is due: it joins its target's queue.
enqueue(Slot, Key, State = #{ queues := Queues }) ->
    Target = target_of(Slot, Key, State),
    touch(Target,
        State#{ queues := Queues#{ Target => queue:in({Slot, Key},
            maps:get(Target, Queues, queue:new())) } }).

touch(Target, State = #{ touched := Touched }) ->
    State#{ touched := Touched#{ Target => true } }.

%%% A step.

%% Move every touched target as far as it goes now: take its due entries up
%% to its room in flight, sign the ones that need it (and a few more behind
%% them), then write the rows and commit them once, and only then post. A
%% signed message is never posted before it is durable.
step(State0) ->
    State1 = due(State0),
    {State2, Posts} =
        maps:fold(fun(Target, _, Acc) -> move(Target, Acc) end,
            {State1#{ touched := #{} }, []}, maps:get(touched, State1)),
    State3 = commit(State2),
    State4 = lists:foldl(fun spawn_post/2, State3, Posts),
    backlog(State4),
    State4#{ signed := #{}, rows := #{} }.

%% The entries whose backoff has run out are due again.
due(State = #{ timers := Timers }) ->
    Now = now_ms(),
    case gb_sets:is_empty(Timers) of
        true -> State;
        false ->
            case gb_sets:take_smallest(Timers) of
                {{Due, Slot, Key}, Rest} when Due =< Now ->
                    due(enqueue(Slot, Key, State#{ timers := Rest }));
                _ -> State
            end
    end.

move(Target, {State = #{ queues := Queues }, Posts}) ->
    case queue:is_empty(maps:get(Target, Queues, queue:new())) of
        true -> {State, Posts};
        false ->
            case target_process(Target, State) of
                {ok, Process, State2} -> take(Target, Process, State2, Posts);
                {terminal, Reason, State2} -> {terminal_all(Target, Reason, State2), Posts};
                {wait, State2} -> {State2, Posts}
            end
    end.

%% Take as many of the target's due entries as it has room for in flight.
take(Target, Process, State = #{ queues := Queues, inflight := Inflight }, Posts) ->
    Room = ?TARGET_INFLIGHT - maps:get(Target, Inflight, 0),
    {Taken, Rest} = split(Room, maps:get(Target, Queues)),
    State2 = State#{ queues := Queues#{ Target := Rest } },
    {State3, Posts2} =
        lists:foldl(fun(Entry, Acc) -> prepare(Target, Process, Entry, Acc) end,
            {State2, Posts}, Taken),
    Entries = maps:get(entries, State),
    case lists:any(fun(E) -> maps:get(q, maps:get(E, Entries)) =/= signed end, Taken) of
        true -> {sign_ahead(Target, Process, queue:to_list(Rest), State3), Posts2};
        false -> {State3, Posts2}
    end.

split(N, Queue) when N =< 0 -> {[], Queue};
split(N, Queue) ->
    {Front, Back} = queue:split(min(N, queue:len(Queue)), Queue),
    {queue:to_list(Front), Back}.

%% An entry about to be posted: signed now if `q' does not hold it yet.
prepare(Target, Process, {Slot, Key}, {State, Posts}) ->
    case maps:get({Slot, Key}, maps:get(entries, State)) of
        #{ q := signed } -> {posting(Target, State), [{Slot, Key} | Posts]};
        #{ q := Q } ->
            case sign(Target, Process, Slot, Key, Q, State) of
                {ok, State2} -> {posting(Target, State2), [{Slot, Key} | Posts]};
                {terminal, Reason, State2} ->
                    {finish(Slot, Key, terminal_receipt(Target, Reason), State2), Posts};
                {retry, State2} ->
                    record(delivery_sign_retry),
                    {backoff(Slot, Key, State2), Posts}
            end
    end.

posting(Target, State = #{ inflight := Inflight }) ->
    State#{ inflight := Inflight#{ Target => maps:get(Target, Inflight, 0) + 1 } }.

%% The target's next unsigned entries are signed with the ones being posted,
%% so the commit before those posts makes them durable too and each of them
%% posts later without a commit of its own.
sign_ahead(Target, Process, Waiting, State) ->
    lists:foldl(
        fun({Slot, Key}, Acc) ->
            case maps:get({Slot, Key}, maps:get(entries, Acc)) of
                #{ q := new } ->
                    case sign(Target, Process, Slot, Key, new, Acc) of
                        {ok, Acc2} -> Acc2;
                        {_, Acc2} -> Acc2
                    end;
                _ -> Acc
            end
        end,
        State,
        lists:sublist(Waiting, ?SIGN_AHEAD)
    ).

%% Sign an entry, as its target last asked to be signed (a new entry) or as
%% the scheduler that sent it back said (`{resign, Codec, Location}'). The
%% signed message goes to the step's `signed' map, which `commit/1' writes to
%% `q': the only place a later post reads it from.
sign(Target, Process, Slot, Key, Q, State = #{ hints := Hints, opts := Opts }) ->
    {Codec, Location} =
        case Q of
            new -> maps:get(Target, Hints, {default_codec(Opts), undefined});
            {resign, C, L} -> {C, L}
        end,
    {Msg, State2} = outbox_entry(Slot, Key, State),
    case sign_entry(Process, Msg, Slot, Key, Codec, Location, State2) of
        Signed = {signed, _, _, _, _} ->
            record(delivery_signed),
            #{ signed := SignedMap, entries := Entries } = State2,
            {ok,
                State2#{
                    signed := SignedMap#{ Slot => (maps:get(Slot, SignedMap, #{}))#{ Key => Signed } },
                    entries := maps:update_with({Slot, Key}, fun(E) -> E#{ q := signed } end, Entries)
                }};
        {terminal, Reason} -> {terminal, Reason, State2};
        retry -> {retry, State2}
    end.

outbox_entry(Slot, Key, State = #{ proc_id := ProcID, store := Store, opts := Opts }) ->
    {Outbox, State2} =
        row(<<"o">>, Slot, State,
            fun() ->
                {ok, Row} = get_row(ProcID, <<"o">>, Slot, Store, Opts),
                lib_process_cache:outbox_entries(Row, Opts)
            end),
    {maps:get(Key, Outbox), State2}.

%% A row read once per step, whatever number of its entries the step needs.
row(Kind, Slot, State = #{ rows := Rows }, Read) ->
    case Rows of
        #{ {Kind, Slot} := Row } -> {Row, State};
        _ ->
            Row = Read(),
            {Row, State#{ rows := Rows#{ {Kind, Slot} => Row } }}
    end.

terminal_receipt(Target, Reason) ->
    #{ <<"target">> => Target, <<"status">> => <<"terminal">>,
        <<"reason">> => hb_util:bin(io_lib:format("~0p", [Reason])) }.

%% Every due entry of a target proven not to exist is finished.
terminal_all(Target, Reason, State = #{ queues := Queues }) ->
    lists:foldl(
        fun({Slot, Key}, Acc) -> finish(Slot, Key, terminal_receipt(Target, Reason), Acc) end,
        State#{ queues := Queues#{ Target := queue:new() } },
        queue:to_list(maps:get(Target, Queues))
    ).

%% An entry is finished: its receipt is recorded, and a target owed nothing
%% more is forgotten -- all but how it asked to be signed, which only the
%% few targets that ever sent an entry back have.
finish(Slot, Key, Receipt, State = #{ entries := Entries, owed := Owed }) ->
    {#{ target := Target }, Rest} = maps:take({Slot, Key}, Entries),
    % An entry that left for another node closes its gas chain's +1 once it
    % lands or ends; one finished without an assignment leaves its chain.
    lib_gas_chain:entry_finished(maps:get(proc_id, State), Slot, Key,
        maps:get(<<"status">>, Receipt, undefined) == <<"terminal">>, maps:get(opts, State)),
    State2 =
        case maps:get(Target, Owed) of
            1 ->
                #{ queues := Q, inflight := I, targets := T } = State,
                State#{
                    owed := maps:remove(Target, Owed),
                    queues := maps:remove(Target, Q),
                    inflight := maps:remove(Target, I),
                    targets := maps:remove(Target, T)
                };
            N -> State#{ owed := Owed#{ Target := N - 1 } }
        end,
    receipt(Slot, Key, Receipt, State2#{ entries := Rest }).

receipt(Slot, Key, Receipt, State = #{ slots := Slots, done := Done }) ->
    SS = #{ receipts := R, left := Left } = gb_trees:get(Slot, Slots),
    State2 =
        State#{
            slots := gb_trees:update(Slot, SS#{ receipts := R#{ Key => Receipt }, left := Left - 1 }, Slots)
        },
    case Left - 1 of
        0 -> State2#{ done := [Slot | Done] };
        _ -> State2
    end.

%% Write the step's rows: `q' for each slot signed into, `x' for each slot
%% finished. Only a `q' has to be durable before anything else happens --
%% before its POST -- so only a step that signed something commits, and that
%% one commit also carries the `x' rows written since the last one and the
%% deletes of the `o' and `q' rows those `x' rows replace. A receipt needs no
%% commit of its own: lost to a crash, its entries are posted again with the
%% same bytes and the 409s give the same slots back.
commit(State = #{ signed := Signed, done := [] }) when map_size(Signed) == 0 ->
    State;
commit(State = #{ proc_id := ProcID, store := Store, opts := Opts, slots := Slots,
                  signed := Signed, done := Done, unpurged := Unpurged }) ->
    crash_point(before_flush, State),
    maps:foreach(
        fun(Slot, New) ->
            Old =
                case get_row(ProcID, <<"q">>, Slot, Store, Opts) of
                    {ok, Q} -> Q;
                    not_found -> #{}
                end,
            ok = put_row(ProcID, <<"q">>, Slot, maps:merge(Old, New), Store, Opts)
        end,
        Signed
    ),
    State2 =
        lists:foldl(
            fun(Slot, Acc = #{ slots := S }) ->
                #{ receipts := Receipts } = gb_trees:get(Slot, S),
                ok = put_row(ProcID, <<"x">>, Slot, Receipts, Store, Opts),
                ?event(delivery, {delivered, {process, ProcID}, {slot, Slot},
                    {entries, map_size(Receipts)}}),
                wake(ProcID, Slot, Receipts),
                Acc#{ slots := gb_trees:delete(Slot, S) }
            end,
            State#{ done := [], unpurged := Done ++ Unpurged, slots := Slots },
            lists:usort(Done)
        ),
    case map_size(Signed) of
        0 -> State2;
        _ -> commit_store(State2)
    end.

%% Commit every buffered write and delete the `o' and `q' rows of the slots
%% whose `x' is written: one LMDB transaction, so the deletes are never
%% durable without the `x' rows.
commit_store(State = #{ proc_id := ProcID, store := Store, opts := Opts, unpurged := Slots }) ->
    T0 = erlang:monotonic_time(microsecond),
    ok = lib_process_cache:blob_commit(Store,
        [ key(ProcID, Kind, Slot) || Slot <- lists:usort(Slots), Kind <- [<<"q">>, <<"o">>] ],
        Opts),
    hb_phase_timer:record(delivery_flush, erlang:monotonic_time(microsecond) - T0),
    State#{ unpurged := [] }.

%%% Targets.

%% @doc The process message of a target. A target this node holds is read at
%% once; one the gateway said does not exist is a terminal at once; any other
%% is looked up by a monitored helper, one at a time per target and at most
%% `?LOOKUPS' at once, so a slow or unreachable gateway holds back only the
%% entries of the targets it is asked about.
target_process(Target, State = #{ targets := Targets, opts := Opts }) ->
    case maps:get(Target, Targets, undefined) of
        {process, Process} -> {ok, Process, State};
        missing -> {terminal, no_process, State};
        {looking, _} -> {wait, State};
        {waiting, _} -> {wait, State};
        Retry ->
            case hb_cache:read(Target, hb_store:scope(Opts, local)) of
                {ok, Process} ->
                    Loaded = hb_cache:ensure_all_loaded(Process, Opts),
                    {ok, Loaded, State#{ targets := Targets#{ Target => {process, Loaded} } }};
                _ ->
                    case missing(Target, missing_ttl(Opts), Opts) of
                        true -> {terminal, no_process, State};
                        false ->
                            Delay = case Retry of {retry, D} -> D; _ -> undefined end,
                            {wait, lookup(Target, Delay, State)}
                    end
            end
    end.

missing_ttl(Opts) ->
    hb_opts:get(<<"push-missing-target-ttl">>, ?DEFAULT_MISSING_TARGET_TTL, Opts).

%% A target whose entries are all notices (`Credit-Notice', `Debit-Notice',
%% ...) is most often a wallet: a bulk payout or an airdrop sends thousands,
%% and none of them is a process anywhere. They are looked up together, in
%% batched probes (`probe_targets/2'), so they cost a gateway query per
%% hundred, not a lookup each; any other target has its own lane
%% (`?LOOKUPS' places), so a message to a process never waits behind them.
lookup(Target, Delay, State) ->
    case notice_only(Target, State) of
        true -> probe(Target, Delay, State);
        false -> lookup_one(Target, Delay, State)
    end.

notice_only(Target, #{ queues := Queues, entries := Entries }) ->
    Queued = queue:to_list(maps:get(Target, Queues, queue:new())),
    Queued =/= [] andalso
        lists:all(fun(E) -> maps:get(notice, maps:get(E, Entries, #{}), false) end, Queued).

%% Whether an outbox entry is a notice: an action ending in `-Notice'.
notice(Msg) when is_map(Msg) ->
    case hb_maps:get(<<"action">>, Msg, undefined, #{}) of
        A when is_binary(A), byte_size(A) > 7 ->
            string:lowercase(binary:part(A, byte_size(A) - 7, 7)) == <<"-notice">>;
        _ -> false
    end;
notice(_) -> false.

probe(Target, Delay, State = #{ targets := Targets, probes := Waiting }) ->
    next_probe(State#{ targets := Targets#{ Target => {looking, Delay} },
        probes := queue:in(Target, Waiting) }).

next_probe(State = #{ probing := true }) -> State;
next_probe(State = #{ probes := Waiting, targets := Targets, helpers := Helpers, opts := Opts }) ->
    {Batch, Rest} = probe_batch(Waiting, Targets, []),
    case Batch of
        [] -> State#{ probes := Rest };
        _ ->
            ServerID = get(server_id),
            Self = self(),
            {Pid, Mon} =
                spawn_monitor(fun() ->
                    put(server_id, ServerID),
                    Self ! {probed, self(), probe_targets(Batch, Opts)}
                end),
            State#{ probes := Rest, probing := true,
                helpers := Helpers#{ Pid => {Mon, {probe, Batch}, now_ms()} } }
    end.

probe_batch(Waiting, _Targets, Acc) when length(Acc) >= ?PROBE_BATCH -> {lists:reverse(Acc), Waiting};
probe_batch(Waiting, Targets, Acc) ->
    case queue:out(Waiting) of
        {empty, _} -> {lists:reverse(Acc), Waiting};
        {{value, T}, Rest} ->
            case Targets of
                #{ T := {looking, _} } ->
                    case lists:member(T, Acc) of
                        true -> probe_batch(Rest, Targets, Acc);
                        false -> probe_batch(Rest, Targets, [T | Acc])
                    end;
                _ -> probe_batch(Rest, Targets, Acc)
            end
    end.

probed(Results, State) ->
    next_probe(lists:foldl(fun({T, R}, Acc) -> resolve(T, R, Acc) end,
        State#{ probing := false }, Results)).

lookup_one(Target, Delay, State = #{ targets := Targets, free_lookups := 0, lookups := Waiting }) ->
    State#{ targets := Targets#{ Target => {looking, Delay} }, lookups := queue:in(Target, Waiting) };
lookup_one(Target, Delay, State = #{ targets := Targets, free_lookups := Free, helpers := Helpers, opts := Opts }) ->
    ServerID = get(server_id),
    Self = self(),
    {Pid, Mon} =
        spawn_monitor(fun() ->
            put(server_id, ServerID),
            Self ! {looked_up, self(), read_target(Target, Opts)}
        end),
    State#{
        targets := Targets#{ Target => {looking, Delay} },
        free_lookups := Free - 1,
        helpers := Helpers#{ Pid => {Mon, {lookup, Target}, now_ms()} }
    }.

%% A lookup answered: its place goes to the next target waiting for one.
looked_up(Target, Result, State = #{ free_lookups := Free }) ->
    next_lookup((resolve(Target, Result, State))#{ free_lookups := Free + 1 }).

%% What a lookup or a probe found for a target it was looking for.
resolve(Target, Result, State = #{ targets := Targets, opts := Opts }) ->
        case Targets of
            #{ Target := {looking, Delay} } ->
                case Result of
                    {ok, Process} ->
                        touch(Target, State#{ targets := Targets#{ Target :=
                            {process, hb_cache:ensure_all_loaded(Process, Opts)} } });
                    {error, Miss} when Miss == not_found; Miss == recently_not_found ->
                        % Two misses at least `push-missing-confirm-ms' apart
                        % (`read_target/2'): a proven terminal for every entry.
                        touch(Target, State#{ targets := Targets#{ Target := missing } });
                    {error, {soft_miss, RetryMs}} ->
                        % A first miss: a process spawned moments ago, or a
                        % gateway wrongly empty, would look the same. Its
                        % entries wait, holding nothing else back, and the
                        % lookup is made once more when the miss can be proven.
                        record(delivery_lookup_soft_miss),
                        erlang:send_after(RetryMs, self(), {lookup_retry, Target}),
                        State#{ targets := Targets#{ Target := {waiting, RetryMs} } };
                    _ ->
                        % The gateway could not answer: ask again later. The
                        % entries wait unsigned; nothing is given up.
                        record(delivery_lookup_retry),
                        Next = next_backoff(Delay),
                        erlang:send_after(Next, self(), {lookup_retry, Target}),
                        State#{ targets := Targets#{ Target := {waiting, Next} } }
                end;
            _ -> State
        end.

next_lookup(State = #{ lookups := Waiting, targets := Targets }) ->
    case queue:out(Waiting) of
        {empty, _} -> State;
        {{value, Target}, Rest} ->
            case Targets of
                #{ Target := {looking, Delay} } ->
                    lookup_one(Target, Delay, State#{ lookups := Rest });
                _ -> next_lookup(State#{ lookups := Rest })
            end
    end.

next_backoff(undefined) -> ?FIRST_BACKOFF_MS;
next_backoff(Prev) -> min(?MAX_BACKOFF_MS, Prev * 2).

%% An entry backs off on its own, from its own last delay.
backoff(Slot, Key, State = #{ entries := Entries }) ->
    Entry = maps:get({Slot, Key}, Entries),
    backoff_for(Slot, Key, next_backoff(maps:get(delay, Entry, undefined)), State).

%% An entry whose target said when to post it again waits that long, between
%% the first and the longest backoff, instead of doubling its last delay.
backoff(Slot, Key, AfterMs, State) ->
    backoff_for(Slot, Key, min(?MAX_BACKOFF_MS, max(?FIRST_BACKOFF_MS, AfterMs)), State).

backoff_for(Slot, Key, Delay, State = #{ entries := Entries, timers := Timers }) ->
    Entry = maps:get({Slot, Key}, Entries),
    State#{
        entries := Entries#{ {Slot, Key} := Entry#{ delay => Delay } },
        timers := gb_sets:add({now_ms() + Delay, Slot, Key}, Timers)
    }.

now_ms() -> erlang:monotonic_time(millisecond).

record(Counter) -> hb_phase_timer:record(Counter, 0).

default_codec(Opts) ->
    hb_opts:get(scheduler_default_commitment_spec, <<"httpsig@1.0">>, Opts).

%%% Signing.

%% @doc Sign one outbox entry for its target: evaluate it if it asks for an
%% evaluation, stamp its provenance, and commit it under the target's policy.
%% A signing that fails is retried (`retry'): it may have failed for a reason
%% that passes (a store read, a policy that could not be resolved).
sign_entry(TargetProcess, RawMsg, Slot, Key, Codec, Location, State = #{ origin := Origin0, opts := Opts }) ->
    try
        crash_point(sign, State),
        Target = entry_target(RawMsg),
        MsgToPush =
            case maybe_evaluate_message(process_target(RawMsg, Opts), Opts) of
                {ok, R} -> R;
                Err ->
                    #{
                        <<"resolve">> => <<"error">>,
                        <<"target">> => maps:get(<<"process">>, Origin0),
                        <<"status">> => 400,
                        <<"outbox-index">> => Key,
                        <<"reason">> => Err,
                        <<"source">> => RawMsg
                    }
            end,
        Origin =
            Origin0#{
                <<"from-slot">> => Slot,
                <<"from-outbox-key">> => Key,
                <<"from-entry">> => hb_message:id(RawMsg, all, Opts)
            },
        Augmented =
            case Location of
                undefined -> augment_message(Origin, MsgToPush, Opts);
                _ -> normalize_message(augment_message(Origin, MsgToPush, Opts), Opts)
            end,
        % The gas its chain forwards with it to the node it leaves for, signed
        % in with the rest; nothing for a process on this node, and never
        % what the process wrote (`lib_gas_chain:stamp/4').
        Stamped = lib_gas_chain:stamp(Augmented, Target, Location, Opts),
        Signed = apply_security(Stamped, TargetProcess, Codec, maps:get(sign_opts, State, Opts)),
        case hb_message:signers(Signed, Opts) of
            [] -> {terminal, no_signer};
            _ ->
                {signed, Target, Codec, Location,
                    hb_cache:ensure_all_loaded(Signed, Opts)}
        end
    catch
        Class:Reason:Stack ->
            ?event(delivery, {sign_failed, {slot, Slot}, {key, Key},
                {class, Class}, {reason, Reason}, {stack, {trace, Stack}}}),
            retry
    end.

%%% Posting.

%% A post runs in a monitored helper with the signed message as `q' holds it:
%% from this step's commit, or read from the row.
spawn_post({Slot, Key}, State = #{ opts := Opts, targets := Targets, helpers := Helpers }) ->
    {{signed, Target, Codec, Location, Signed}, State2} = signed_message(Slot, Key, State),
    Self = self(),
    TargetProcess =
        case maps:get(Target, Targets, undefined) of
            {process, P} -> P;
            _ -> undefined
        end,
    ServerID = get(server_id),
    Post = post_fun(Opts),
    % Only this node's own scheduler can refuse bytes for good: a target it
    % schedules, posted here. Any other answer -- a remote scheduler's, even
    % when this node proxied the post to it -- can be retried.
    Where =
        case Location == undefined andalso schedules(Target, TargetProcess, Opts) of
            true -> local;
            false -> remote
        end,
    Where == remote andalso join_cross_node(maps:get(proc_id, State), Opts),
    {Pid, Mon} =
        spawn_monitor(fun() ->
            put(server_id, ServerID),
            Outcome = classify(Post(TargetProcess, Target, Location, Signed, Opts), Where, Opts),
            Self ! {posted, self(), hb_message:id(Signed, all, Opts), {Codec, Location}, Outcome}
        end),
    State2#{ helpers := Helpers#{ Pid => {Mon, {post, Slot, Key}, now_ms()} } }.

%% A local process that sends to a process scheduled on another node is
%% fingerprinted: that node admits the push only once it can verify the
%% sender's schedule on Arweave, so every cross-node sender must be archived
%% (its uploader started, windows from slot 0, the backward closure of its own
%% senders following from its uploader's history scan). A sender to local
%% processes only costs nothing. Checked once per deliverer and source; marked
%% only when this node publishes and schedules the source, and only the first
%% time (`dev_scheduler_uploader:mark/2' is idempotent).
join_cross_node(ProcID, Opts) ->
    % Asked again at most once a minute per source: each ask also has the
    % source's uploader post its pending window soon (one item per burst of
    % cross-node pushes), and joining twice is nothing.
    Now = now_ms(),
    case get({delivery_cross_node, ProcID}) of
        At when is_integer(At), Now - At < ?CROSS_NODE_ASK_MS -> true;
        _ ->
            try
                case schedules(ProcID, undefined, Opts) of
                    true ->
                        % The scheduler device owns the archived set: the join
                        % goes through it, as the boot sweep does.
                        {ok, #{ <<"joined">> := Joined }} =
                            hb_ao:raw(<<"scheduler@1.0">>, #{},
                                #{ <<"path">> => <<"fingerprint-join">> },
                                Opts#{ <<"scheduler-fingerprint-join">> => ProcID }),
                        Joined andalso record(delivery_cross_node_join);
                    false -> ok
                end,
                % Only a check that ran is remembered: a failed one is tried
                % again at the next remote post.
                put({delivery_cross_node, ProcID}, Now)
            catch Class:Reason ->
                ?event(warning, {delivery_cross_node_join_failed, {process, ProcID},
                    {class, Class}, {reason, Reason}})
            end,
            true
    end.

signed_message(Slot, Key, State = #{ signed := Signed, proc_id := ProcID, store := Store, opts := Opts }) ->
    case Signed of
        #{ Slot := #{ Key := Msg } } -> {Msg, State};
        _ ->
            {Q, State2} =
                row(<<"q">>, Slot, State,
                    fun() ->
                        {ok, Row} = get_row(ProcID, <<"q">>, Slot, Store, Opts),
                        Row
                    end),
            {maps:get(Key, Q), State2}
    end.

%% A post came back: its place in flight is free.
landed(Slot, Key, State = #{ inflight := Inflight }) ->
    Target = target_of(Slot, Key, State),
    touch(Target, State#{ inflight := maps:update_with(Target, fun(N) -> N - 1 end, Inflight) }).

-ifdef(TEST).
%% A test may stand in for the network: `delivery-test-post' is called as
%% `Fun(TargetProcess, Target, Location, Signed, Opts, RealPost)'.
post_fun(Opts) ->
    case hb_opts:get(<<"delivery-test-post">>, undefined, Opts) of
        Fun when is_function(Fun, 6) ->
            fun(TP, T, L, S, O) -> Fun(TP, T, L, S, O, fun post_signed/5) end;
        _ -> fun post_signed/5
    end.

%% A test may lose a slot's `{ready, Slot}' cast, as a race would:
%% `delivery-test-drop-ready' in the computing caller's options.
drop_ready(Opts) -> hb_opts:get(<<"delivery-test-drop-ready">>, false, Opts) == true.

%% A test may stop the deliverer dead at a point of its work, as a crash or a
%% `kill -9' of the node would: `delivery-test-crash' names the point. With
%% `{raise, Point, Counter}' the deliverer fails there once, as a bug would;
%% with `{hang, Point, Counter}' it stops there once and never comes back, as
%% a call that never answers would.
crash_point(Point, #{ opts := Opts }) ->
    case hb_opts:get(<<"delivery-test-crash">>, undefined, Opts) of
        Point -> exit(self(), kill);
        {raise, Point, Counter} ->
            case counters:get(Counter, 1) of
                0 -> counters:add(Counter, 1, 1), erlang:error(test_crash);
                _ -> ok
            end;
        {hang, Point, Counter} ->
            case counters:get(Counter, 1) of
                0 -> counters:add(Counter, 1, 1), receive after infinity -> ok end;
                _ -> ok
            end;
        _ -> ok
    end.
-else.
post_fun(_Opts) -> fun post_signed/5.
drop_ready(_Opts) -> false.
crash_point(_Point, _State) -> ok.
-endif.

%% @doc Post a signed message: to the target's scheduler through this node
%% (which proxies it to a remote scheduler the node routes to), or to the
%% remote location a 307 named. A local post is marked as a delivery, with
%% the `from-process' this deliverer stamped and signed, for the scheduler's
%% `on/schedule' hook (`dev_scheduler:schedule_source/2'), which also runs
%% when the scheduler proxies it. A post to a remote location passes the hook
%% here, as a delivery that leaves (`remote'), before it is sent: the node
%% whose process sent a message charges for it, wherever it goes.
post_signed(TargetProcess, Target, undefined, Signed, Opts) ->
    Process =
        case TargetProcess of
            undefined ->
                {ok, P} = read_target(Target, Opts),
                P;
            P -> P
        end,
    Source =
        case hb_maps:get(<<"from-process">>, Signed, undefined, Opts) of
            undefined -> #{ <<"schedule-source">> => <<"delivery">> };
            From ->
                #{ <<"schedule-source">> => <<"delivery">>, <<"from-process">> => From }
        end,
    hb_ao:resolve(
        {as, <<"process@1.0">>, Process},
        #{
            <<"path">> => <<"schedule">>,
            <<"method">> => <<"POST">>,
            <<"body">> => Signed,
            <<"priv">> => Source
        },
        Opts#{ <<"cache-control">> => [<<"no-store">>] }
    );
post_signed(_TargetProcess, Target, Location, Signed, Opts) ->
    % `location' names the node it leaves for: gas that travels with a hop is
    % that node's to bill (`dev_gas_ledger').
    Departure =
        case hb_maps:get(<<"from-process">>, Signed, undefined, Opts) of
            undefined ->
                #{ <<"source">> => <<"delivery">>, <<"remote">> => true,
                    <<"location">> => Location };
            From ->
                #{
                    <<"source">> => <<"delivery">>,
                    <<"from-process">> => From,
                    <<"remote">> => true,
                    <<"location">> => Location
                }
        end,
    case lib_process:schedule_hook(Target, Signed, Departure, Opts) of
        true ->
            {Node, RedirectPath} = parse_redirect(Location, Opts),
            Path = remote_path(Target, find_type(Signed, Opts), RedirectPath),
            hb_http:post(Node, Path, hb_maps:without([<<"path">>], Signed, Opts), Opts);
        {error, Refusal} -> {error, Refusal}
    end.

%% @doc Where a delivery is posted on another node. A location record names
%% only the node (`https://host'), and its root is not a scheduler: there the
%% message goes to its target's `schedule', as `dev_scheduler' proxies it,
%% which the receiving node prices as the write it is. A location with a path
%% is followed as it is.
remote_path(_Target, <<"Process">>, _RedirectPath) -> <<"/schedule">>;
remote_path(Target, _Type, RedirectPath)
        when RedirectPath == undefined; RedirectPath == <<>>; RedirectPath == <<"/">> ->
    [ProcID | _] = binary:split(Target, [<<"?">>, <<"&">>]),
    <<"/", ProcID/binary, "/schedule">>;
remote_path(_Target, _Type, RedirectPath) -> RedirectPath.

%% @doc What a scheduler's answer to a POST means for the entry
%% (paralith-mono LEDGERS_V3.md 12.8 a3). Done: a 200 or 409 carrying the
%% integer slot it was assigned. Signed again: a 307 or 422. Retried: 503
%% and 429 (after their `retry-after'), 408, 425, 502, 504, a transport
%% error, and a 402 that is not the end of the entry's gas chain; a 402
%% `awaiting-settlement' is retried once the sending node settles
%% (`awaiting'). Terminal, its gas chain's +1 closed: every other status.
%% This node's own scheduler (`local') is the exception for 404, which it
%% answers while a message it is to schedule is still loading.
classify({ok, Res}, Where, Opts) when is_map(Res) ->
    by_status(status(Res, 200, Opts), Where, Res, Opts);
classify({error, Res}, Where, Opts) when is_map(Res) ->
    by_status(status(Res, undefined, Opts), Where, Res, Opts);
classify(_, _Where, _Opts) -> retry.

by_status(200, _Where, Res, Opts) -> assigned(assigned, Res, Opts);
by_status(409, _Where, Res, Opts) -> assigned(already, Res, Opts);
by_status(307, _Where, Res, Opts) ->
    case hb_ao:get(<<"location">>, Res, not_found, Opts) of
        Location when is_binary(Location) -> {redirect, Location};
        _ -> retry
    end;
by_status(422, _Where, _Res, _Opts) -> downgrade;
% The node's gas hook ended the entry's chain (`dev_gas_ledger', `gas'
% `exhausted' or `unpayable'): never assigned, and never will be.
by_status(402, _Where, Res, Opts) ->
    case hb_ao:get(<<"gas">>, Res, undefined, Opts) of
        G when G == <<"exhausted">>; G == <<"unpayable">> -> {terminal, 402};
        <<"awaiting-settlement">> ->
            case told(Res, Opts) of
                {retry, Ms} -> {awaiting, Ms};
                retry -> {awaiting, undefined}
            end;
        _ -> retry
    end;
by_status(S, _Where, Res, Opts) when S == 503; S == 429 ->
    % A verifying door names when the entry is worth posting again
    % (`dev_scheduler_follower:retry_after/3').
    told(Res, Opts);
by_status(S, _Where, _Res, _Opts) when S == 408; S == 425; S == 502; S == 504 -> retry;
by_status(404, local, _Res, _Opts) -> retry;
% A target its node retired (`process-compute-deny', 410), a sender no
% policy admits (403), a message the node cannot read or will not take:
% assigned nothing, ever. Retried, every entry to it stayed in flight, and
% so did the chain that sent it: ~400k parked chains a day on each Paralith
% game shard, whose Market.Cancel went to the dead companion market
% (2026-12-10).
by_status(S, _Where, _Res, _Opts) when is_integer(S), S >= 400, S =< 599 -> {terminal, S};
by_status(_, _Where, _Res, _Opts) -> retry.

%% A retry after the `retry-after' the answer names, in seconds; an
%% ordinary retry without a readable one.
told(Res, Opts) ->
    case hb_util:safe_int(hb_ao:get(<<"retry-after">>, Res, undefined, Opts)) of
        {ok, Secs} when Secs > 0 -> {retry, Secs * 1000};
        _ -> retry
    end.

%% A receipt carries the slot the target gave, as an integer, or there is no
%% receipt yet: the repost is answered 409 with it.
assigned(Kind, Res, Opts) ->
    case hb_ao:get(<<"slot">>, Res, undefined, Opts) of
        N when is_integer(N), N >= 0 -> {Kind, N};
        B when is_binary(B) ->
            case hb_util:safe_int(B) of
                {ok, N} when N >= 0 -> {Kind, N};
                _ -> retry
            end;
        _ -> retry
    end.

status(Res, Default, Opts) ->
    case hb_ao:get(<<"status">>, Res, Default, Opts) of
        S when is_integer(S) -> S;
        S when is_binary(S) ->
            case hb_util:safe_int(S) of {ok, I} -> I; _ -> Default end;
        Other -> Other
    end.

outcome(Slot, Key, ID, {Codec, Location}, Outcome, State = #{ proc_id := ProcID, hints := Hints }) ->
    Target = target_of(Slot, Key, State),
    ?event(delivery, {posted, {process, ProcID}, {slot, Slot}, {key, Key},
        {target, Target}, {outcome, Outcome}}),
    record(outcome_counter(Outcome)),
    crash_point(after_post, State),
    case Outcome of
        {Assigned, AssignedSlot} when Assigned == assigned; Assigned == already ->
            finish(Slot, Key,
                #{ <<"id">> => ID, <<"target">> => Target, <<"slot">> => AssignedSlot },
                State);
        {terminal, Status} ->
            finish(Slot, Key,
                #{ <<"id">> => ID, <<"target">> => Target,
                    <<"status">> => <<"terminal">>, <<"code">> => Status },
                State);
        {redirect, NewLocation} ->
            % Not assigned: signed again for the location, like a new entry,
            % and so is every later entry of this target.
            resign(Slot, Key, {Codec, NewLocation}, State#{ hints := Hints#{ Target => {Codec, NewLocation} } });
        downgrade when Codec =/= <<"ans104@1.0">> ->
            Signing = {<<"ans104@1.0">>, Location},
            resign(Slot, Key, Signing, State#{ hints := Hints#{ Target => Signing } });
        {retry, AfterMs} ->
            backoff(Slot, Key, AfterMs, State);
        {awaiting, AfterMs} ->
            % The target's node holds this hop until this node settles what
            % it owes it: say so, so the settlement goes now.
            lib_gas_chain:awaiting(Location, maps:get(opts, State)),
            case AfterMs of
                undefined -> backoff(Slot, Key, State);
                _ -> backoff(Slot, Key, AfterMs, State)
            end;
        _ ->
            backoff(Slot, Key, State)
    end.

resign(Slot, Key, {Codec, Location}, State = #{ entries := Entries }) ->
    enqueue(Slot, Key,
        State#{ entries := maps:update_with({Slot, Key},
            fun(E) -> E#{ q := {resign, Codec, Location} } end, Entries) }).

%% Every answered post is a row of the message trace (`hb_msg_trace'): the
%% target's slot, when it gave one, is the child of this slot.
trace(Slot, Key, ID, Outcome, Posted, State = #{ proc_id := ProcID }) ->
    {Kind, TSlot} =
        case Outcome of
            {K, S} when K == assigned; K == already; K == terminal; K == redirect -> {K, S};
            K when is_atom(K) -> {K, null};
            {retry, _} -> {retry, null};
            {awaiting, _} -> {retry, null};
            _ -> {other, null}
        end,
    hb_msg_trace:delivered(ProcID, Slot, target_of(Slot, Key, State), Kind,
        case is_integer(TSlot) of true -> TSlot; false -> null end, Posted, ID).

outcome_counter({assigned, _}) -> delivery_assigned;
outcome_counter({already, _}) -> delivery_already;
outcome_counter({terminal, _}) -> delivery_terminal;
outcome_counter({redirect, _}) -> delivery_resign;
outcome_counter(downgrade) -> delivery_resign;
outcome_counter(retry) -> delivery_retry;
outcome_counter({retry, _}) -> delivery_retry;
outcome_counter({awaiting, _}) -> delivery_retry.

wake(ProcID, Slot, Receipts) ->
    ensure_table(?WAITERS, ordered_set),
    wake(ProcID, Slot, Receipts, ets:next(?WAITERS, {ProcID, Slot, 0})).

%% Every reference sorts after 0, so the walk visits only this slot's rows.
wake(ProcID, Slot, Receipts, Key = {ProcID, Slot, Ref}) ->
    Next = ets:next(?WAITERS, Key),
    case ets:lookup(?WAITERS, Key) of
        [{_, Pid}] -> Pid ! {delivered, Ref, Receipts};
        [] -> ok
    end,
    ets:delete(?WAITERS, Key),
    wake(ProcID, Slot, Receipts, Next);
wake(_ProcID, _Slot, _Receipts, _) ->
    ok.

%% This deliverer's row of the node's backlog (`metrics/0'), and its beat: it
%% finished a step just now (`watch/1').
backlog(#{ proc_id := ProcID, slots := Slots, entries := Entries }) ->
    ensure_table(?BACKLOG, set),
    Oldest =
        case gb_trees:is_empty(Slots) of
            true -> none;
            false -> maps:get(since, element(2, gb_trees:smallest(Slots)))
        end,
    ets:insert(?BACKLOG, {ProcID, self(), map_size(Entries), Oldest, now_ms()}).

%% A beat outside a step: on registering, and before waiting to start again.
%% The backlog it last reported, if it is this deliverer's, is kept.
beat(ProcID) ->
    ensure_table(?BACKLOG, set),
    Self = self(),
    case ets:lookup(?BACKLOG, ProcID) of
        [{_, Self, N, Oldest, _}] -> ets:insert(?BACKLOG, {ProcID, Self, N, Oldest, now_ms()});
        _ -> ets:insert(?BACKLOG, {ProcID, Self, 0, none, now_ms()})
    end.

%%% The watchdog.

%% @doc Make sure the delivery store of `Opts' has its watchdog: one process
%% per store, outside every deliverer, that keeps the invariant in the module
%% header. Started by the boot sweep and by every `ensure/2', so the node
%% always has one once anything has been owed.
watch(Opts) ->
    case store(Opts) of
        none -> ok;
        Store ->
            Name = {delivery_watchdog, store_name(Store)},
            case hb_name:lookup(Name) of
                Pid when is_pid(Pid) -> ok;
                _ ->
                    ServerID = get(server_id),
                    WOpts = deliverer_opts(Opts),
                    _ = hb_name:singleton(Name, fun() ->
                        put(server_id, ServerID),
                        watchdog(Name, WOpts, #{})
                    end),
                    ok
            end
    end.

%% `Seen' is `{ProcID, Slot} => FirstSeenMs' for every slot owed at the last
%% reading: how long a slot has been owed, whoever holds it.
watchdog(Name, Opts, Seen) ->
    receive after rescan_ms(Opts) -> ok end,
    Seen2 =
        try watch_once(Name, Opts, Seen)
        catch Class:Reason:Stack ->
            ?event(warning, {delivery_watchdog_failed, {class, Class},
                {reason, Reason}, {stack, {trace, Stack}}}),
            Seen
        end,
    watchdog(Name, Opts, Seen2).

watch_once(Name, Opts, Seen) ->
    ensure_table(?BACKLOG, set),
    Now = now_ms(),
    StallMs = stall_ms(Opts),
    Owed = pending(Opts),
    lists:foreach(fun({ProcID, _}) -> keep_alive(ProcID, Now, StallMs, Opts) end, Owed),
    Seen2 =
        maps:from_list(
            [ {{P, S}, maps:get({P, S}, Seen, Now)} || {P, Slots} <- Owed, S <- Slots ]),
    Overdue = lists:usort([ P || {{P, _}, T} <- maps:to_list(Seen2), Now - T >= StallMs ]),
    ensure_table(?WATCH, set),
    ets:insert(?WATCH,
        {Name, length(Overdue), lists:max([0 | [ Now - T || T <- maps:values(Seen2) ]]) div 1000}),
    Seen2.

%% A process owed a slot has a deliverer that serves this watchdog's store
%% and beat within `StallMs', or gets a new one. One that is stopped, or
%% serves another store, is killed first, and waited for, so two never run
%% at once; one that will not die by the next reading is tried again then.
keep_alive(ProcID, Now, StallMs, Opts) ->
    ensure_table(?SERVES, set),
    Mine = store_name(store(Opts)),
    case hb_name:lookup({delivery, ProcID}) of
        Pid when is_pid(Pid) ->
            case {ets:lookup(?SERVES, ProcID), ets:lookup(?BACKLOG, ProcID)} of
                {[{_, Pid, Other}], _} when Other =/= Mine ->
                    ?event(warning, {deliverer_wrong_store, {process, ProcID},
                        {serves, Other}, {owed_in, Mine}}),
                    record(delivery_wrong_store),
                    replace(ProcID, Pid, Opts);
                {_, [{_, Pid, _, _, Beat}]} when Now - Beat < StallMs -> ok;
                {_, [{_, Pid, _, _, Beat}]} ->
                    ?event(warning, {deliverer_stalled, {process, ProcID},
                        {since_beat_ms, Now - Beat},
                        {at, erlang:process_info(Pid, current_stacktrace)}}),
                    record(delivery_stalled),
                    replace(ProcID, Pid, Opts);
                _ ->
                    % No beat of its own on record: it is judged from now.
                    ets:insert(?BACKLOG, {ProcID, Pid, 0, none, Now})
            end;
        _ -> start(ProcID, Opts)
    end.

%% Kill a deliverer and start another once it is gone.
replace(ProcID, Pid, Opts) ->
    Mon = erlang:monitor(process, Pid),
    exit(Pid, kill),
    receive {'DOWN', Mon, process, Pid, _} -> start(ProcID, Opts)
    after 5000 -> erlang:demonitor(Mon, [flush])
    end.

%% Start a deliverer without waiting for its start: the watchdog never waits
%% on one, and a start that stops is the next reading's to replace.
start(ProcID, Opts) ->
    ServerID = get(server_id),
    spawn(fun() ->
        put(server_id, ServerID),
        case ensure(ProcID, Opts) of
            {ok, _} -> ok;
            {error, Reason} ->
                record(delivery_refused),
                ?event(delivery, {deliverer_refused, {process, ProcID}, {reason, Reason}})
        end
    end),
    ok.

stall_ms(Opts) ->
    max(1, hb_util:int(hb_opts:get(<<"delivery-stall-ms">>, 2 * rescan_ms(Opts), Opts))).

%%% Rows.

store(Opts) -> lib_process_cache:delivery_store(Opts).

store_name(none) -> none;
store_name(Store) -> maps:get(<<"name">>, Store, Store).

key(ProcID, Kind, Slot) -> lib_process_cache:blob_key(ProcID, Kind, Slot).

put_row(ProcID, Kind, Slot, Term, Store, Opts) ->
    lib_process_cache:blob_put(Store, key(ProcID, Kind, Slot),
        lib_process_cache:blob_encode(Term), Opts).

get_row(ProcID, Kind, Slot, Store, Opts) ->
    case lib_process_cache:blob_get(Store, key(ProcID, Kind, Slot), Opts) of
        {ok, Bin} -> {ok, lib_process_cache:blob_decode(Bin)};
        not_found -> not_found
    end.

has_row(ProcID, Kind, Slot, Store, Opts) ->
    get_row(ProcID, Kind, Slot, Store, Opts) =/= not_found.

%% A slot's stored receipts, one per outbox entry. `commitments' is never an
%% entry (lib_process_cache:outbox_entries): a receipt stored under it by a
%% build that kept a signed outbox's commitments is dropped on read, so a push
%% of such a slot answers its real receipts, not HTTP 500 (2026-11-29).
receipts(ProcID, Slot, Store, Opts) ->
    case get_row(ProcID, <<"x">>, Slot, Store, Opts) of
        {ok, Receipts} when is_map(Receipts) ->
            {ok, maps:remove(<<"commitments">>, Receipts)};
        Other -> Other
    end.

%% The `o' rows with no `x': `o' rows are few (they go once delivered), and
%% `x' rows stay as long as their slot's state, so they are read one by one,
%% never listed.
pending_slots(ProcID, Store, Opts) ->
    [ S || S <- lib_process_cache:blob_slots(ProcID, <<"o">>, Store),
           not has_row(ProcID, <<"x">>, S, Store, Opts) ].

%% The table is owned by a process that never exits: a table dies with its
%% owner, and the first caller is usually short-lived.
ensure_table(Name, Type) ->
    case ets:whereis(Name) of
        undefined ->
            Alias = erlang:alias([reply]),
            {Owner, Mon} =
                spawn_monitor(fun() ->
                    try ets:new(Name, [named_table, public, Type]) of
                        _ ->
                            Alias ! {Alias, created},
                            receive after infinity -> ok end
                    catch error:badarg -> Alias ! {Alias, exists}
                    end
                end),
            receive
                {Alias, _} -> ok;
                {'DOWN', Mon, process, Owner, _} -> ok
            end,
            erlang:unalias(Alias),
            erlang:demonitor(Mon, [flush]),
            ok;
        _ -> ok
    end.

%%% Target lookups.

%% @doc Read an outbox target (see `?MISSING_TARGETS'). A remembered miss is
%% read from the local stores only and gives `{error, recently_not_found}'; a
%% local hit clears the entry. A gateway that cannot be reached is
%% `{error, gateway_unavailable}' -- a reason to retry, never a terminal miss.
read_target(Target, Opts) ->
    case hb_signers:known(Target, Opts) of
        % A key that signed a message this node scheduled is a wallet: no
        % store, peer or gateway is asked, and there is no miss to confirm.
        true ->
            forget_soft_miss(Target),
            {error, not_found};
        false -> read_target_unsigned(Target, Opts)
    end.

read_target_unsigned(Target, Opts) ->
    TTL = hb_opts:get(<<"push-missing-target-ttl">>, ?DEFAULT_MISSING_TARGET_TTL, Opts),
    case missing(Target, TTL, Opts) of
        true ->
            case hb_cache:read(Target, hb_store:scope(Opts, local)) of
                {ok, _} = Found ->
                    forget_missing(Target),
                    Found;
                _ -> {error, recently_not_found}
            end;
        false ->
            case hb_cache:read(Target, hb_store:scope(Opts, local)) of
                {ok, _} = Local ->
                    forget_soft_miss(Target),
                    Local;
                _ ->
                    shared_read(Target, Opts, fun() ->
                        case peer_proven_missing(Target, Opts) of
                            true ->
                                forget_soft_miss(Target),
                                remember_missing(Target, TTL, Opts),
                                {error, not_found};
                            false -> read_chain(Target, TTL, Opts)
                        end
                    end)
            end
    end.

%% A target is read by one caller at a time, node-wide, and every other caller
%% asking for it meanwhile gets that read's answer. A wallet is notified by
%% every process an action passes through -- the token it pays with, the pair,
%% the token it buys -- and each of their deliverers asks for it within a few
%% milliseconds, before any answer is remembered; each read walks every store
%% down to the gateway, where they queue together behind its rate (2026-11-29:
%% two reads of each wallet halved what the public node could push).
%%
%% The reader holds `{Target, Pid}'; a waiter writes `{{Target, Pid}}', checks
%% the reader is still there, and waits for its answer or its exit. A reader
%% removes its row before it answers the waiters it finds, so a waiter that
%% wrote after that finds no reader and reads again: the answer is remembered
%% by then, or it reads it itself.
shared_read(Target, Opts, Read) ->
    ensure_table(?READING, set),
    Me = self(),
    case ets:insert_new(?READING, {Target, Me}) of
        true ->
            Outcome = try {ok, Read()} catch Class:Reason:Stack -> {raised, Class, Reason, Stack} end,
            ets:delete_object(?READING, {Target, Me}),
            % A read that raised is, to its waiters, one to try again later.
            Answer = case Outcome of {ok, R} -> R; _ -> {error, read_failed} end,
            [ begin ets:delete(?READING, {Target, W}), W ! {target_read, Target, Answer} end
            || [W] <- ets:match(?READING, {{Target, '$1'}}) ],
            case Outcome of
                {ok, Result} -> Result;
                {raised, C, Why, St} -> erlang:raise(C, Why, St)
            end;
        false ->
            ets:insert(?READING, {{Target, Me}}),
            case ets:lookup(?READING, Target) of
                [{Target, Reader}] when Reader =/= Me ->
                    Mon = erlang:monitor(process, Reader),
                    receive
                        {target_read, Target, Result} ->
                            erlang:demonitor(Mon, [flush]),
                            Result;
                        {'DOWN', Mon, process, Reader, _} ->
                            ets:delete(?READING, {Target, Me}),
                            read_target(Target, Opts)
                    end;
                _ ->
                    ets:delete(?READING, {Target, Me}),
                    receive {target_read, Target, _} -> ok after 0 -> ok end,
                    read_target(Target, Opts)
            end
    end.

read_chain(Target, TTL, Opts) ->
    case hb_cache:read(Target, Opts#{ <<"gateway-report-unavailable">> => true }) of
        {error, not_found} -> confirm_miss(Target, TTL, Opts);
        not_found -> confirm_miss(Target, TTL, Opts);
        {ok, _} = Found ->
            forget_soft_miss(Target),
            Found;
        Other -> Other
    end.

%% @doc Look up many targets at once, as `read_target/2' looks up one, for
%% the targets whose entries are all notices. What can be answered without
%% the network is (a signer, a remembered miss, the local store); the rest is
%% asked of the gateway in one GraphQL query: the IDs it has are read as
%% `read_target/2' reads them, and of those it has not, a trusted peer's
%% proven miss is a miss, a peer that holds one is a hit, and any other is a
%% miss to confirm (`confirm_miss/3'): a soft miss first, and proven by a
%% second probe `push-missing-confirm-ms' later only if every other source
%% the single lookup reads misses it too (`direct_read/2': the node's own
%% stores but the GraphQL ones, i.e. Arweave read directly and the chain
%% index). Fail closed: a process the index has not caught up with is found
%% there, never proven missing. A query that fails answers
%% `gateway_unavailable' for every one, to retry.
probe_targets(Targets, Opts) ->
    TTL = hb_opts:get(<<"push-missing-target-ttl">>, ?DEFAULT_MISSING_TARGET_TTL, Opts),
    {Known, Unknown} =
        lists:foldl(
            fun(T, {K, U}) ->
                case probe_local(T, TTL, Opts) of
                    unknown -> {K, [T | U]};
                    R -> {[{T, R} | K], U}
                end
            end, {[], []}, Targets),
    record(delivery_probe),
    lists:reverse(Known) ++ probe_remote(lists:reverse(Unknown), TTL, Opts).

probe_local(Target, TTL, Opts) ->
    Local = fun() -> hb_cache:read(Target, hb_store:scope(Opts, local)) end,
    case hb_signers:known(Target, Opts) of
        true ->
            forget_soft_miss(Target),
            {error, not_found};
        false ->
            case missing(Target, TTL, Opts) of
                true ->
                    case Local() of
                        {ok, _} = Found -> forget_missing(Target), Found;
                        _ -> {error, recently_not_found}
                    end;
                false ->
                    case Local() of
                        {ok, _} = Found -> forget_soft_miss(Target), Found;
                        _ -> unknown
                    end
            end
    end.

probe_remote([], _TTL, _Opts) -> [];
probe_remote(Targets, TTL, Opts) ->
    case indexed(Targets, Opts) of
        {ok, Indexed} ->
            record(delivery_probe_query),
            bounded_map(
                fun(T) ->
                    case sets:is_element(T, Indexed) of
                        true -> {T, read_target(T, Opts)};
                        false -> {T, probe_unindexed(T, TTL, Opts)}
                    end
                end, Targets, ?PEER_READS);
        {error, Reason} ->
            ?event(delivery, {probe_query_failed, {targets, length(Targets)}, {reason, Reason}}),
            record(delivery_probe_query_failed),
            [{T, {error, gateway_unavailable}} || T <- Targets]
    end.

probe_unindexed(Target, TTL, Opts) ->
    case peer_proven_missing(Target, Opts) of
        true ->
            forget_soft_miss(Target),
            remember_missing(Target, TTL, Opts),
            {error, not_found};
        false ->
            case peer_held(Target, Opts) of
                {ok, _} = Found -> forget_soft_miss(Target), Found;
                _ ->
                    case confirm_due(Target, Opts) andalso direct_read(Target, Opts) of
                        {ok, _} = Found -> forget_soft_miss(Target), Found;
                        {error, gateway_unavailable} = Unavailable -> Unavailable;
                        _ -> confirm_miss(Target, TTL, Opts)
                    end
            end
    end.

%% Whether a miss now would be the one that proves it (`confirm_miss/3').
confirm_due(Target, Opts) ->
    Confirm = hb_util:int(hb_opts:get(<<"push-missing-confirm-ms">>, ?DEFAULT_MISS_CONFIRM_MS, Opts)),
    Confirm =< 0 orelse
        case soft_miss_since(Target) of
            undefined -> false;
            At -> now_ms() - At >= Confirm
        end.

%% A read of `Target' from every store the single lookup reads but the
%% GraphQL ones, whose answer the probe already has: Arweave read directly,
%% the chain index, the peers. A source that cannot be reached is
%% `gateway_unavailable': no proof of a miss.
direct_read(Target, Opts) ->
    Stores = [S || S = #{ <<"store-module">> := Mod } <- as_store_list(hb_opts:get(store, [], Opts)),
        hb_util:atom(Mod) =/= hb_store_gateway],
    try hb_cache:read(Target, Opts#{ store => Stores, <<"gateway-report-unavailable">> => true }) of
        {ok, _} = Found -> Found;
        {error, not_found} -> {error, not_found};
        not_found -> {error, not_found};
        _ -> {error, gateway_unavailable}
    catch _:_ -> {error, gateway_unavailable}
    end.

%% A target a trusted peer holds (the node's `hb_store_remote_node' stores
%% that read a peer's own store, `local-only'): a process spawned there and
%% published nowhere else.
peer_held(Target, Opts) ->
    Stores = [S || S = #{ <<"store-module">> := Mod } <- as_store_list(hb_opts:get(store, [], Opts)),
        hb_util:atom(Mod) == hb_store_remote_node,
        hb_util:atom(maps:get(<<"local-only">>, S, false)) == true],
    case Stores of
        [] -> {error, not_found};
        _ -> try hb_cache:read(Target, Opts#{ store => Stores }) catch _:_ -> {error, not_found} end
    end.

as_store_list(L) when is_list(L) -> [S || S <- L, is_map(S)];
as_store_list(S) when is_map(S) -> [S];
as_store_list(_) -> [].

%% The IDs of `Targets' the gateway's GraphQL index has: one query, any
%% route that answers 200.
indexed(Targets, Opts) ->
    Query = <<"query($ids: [ID!]!) { transactions(ids: $ids, first: 100) { edges { node { id } } } }">>,
    try hb_http:request(
            #{
                <<"multirequest-responses">> => 1,
                <<"multirequest-admissible-status">> => 200,
                <<"method">> => <<"POST">>,
                <<"path">> => <<"/graphql">>,
                <<"content-type">> => <<"application/json">>,
                <<"body">> => hb_json:encode(#{ <<"query">> => Query,
                    <<"variables">> => #{ <<"ids">> => Targets } })
            },
            Opts) of
        {ok, Res} ->
            #{ <<"data">> := #{ <<"transactions">> := #{ <<"edges">> := Edges } } } =
                hb_json:decode(hb_ao:get(<<"body">>, Res, <<>>, Opts)),
            {ok, sets:from_list([Id || #{ <<"node">> := #{ <<"id">> := Id } } <- Edges])};
        Other -> {error, Other}
    catch Class:Reason -> {error, {Class, Reason}}
    end.

%% `F' over `Xs', at most `N' at a time, in order.
bounded_map(F, Xs, N) when length(Xs) =< N ->
    Self = self(),
    Refs = [ begin
                 Ref = make_ref(),
                 spawn_link(fun() -> Self ! {Ref, F(X)} end),
                 Ref
             end || X <- Xs ],
    [ receive {Ref, R} -> R end || Ref <- Refs ];
bounded_map(F, Xs, N) ->
    {Now, Later} = lists:split(N, Xs),
    bounded_map(F, Now, N) ++ bounded_map(F, Later, N).

%% @doc Whether `Target' is proven not a process: a key that signed here
%% (`hb_signers'), or a proven miss (`missing/3'). What `push@1.0/missing'
%% answers a peer.
proven_missing(Target, Opts) ->
    ?IS_ID(Target) andalso
        (hb_signers:known(Target, Opts) orelse
            missing(Target, hb_opts:get(<<"push-missing-target-ttl">>, ?DEFAULT_MISSING_TARGET_TTL, Opts), Opts)).

%% A trusted peer's proven miss is a proof here too (`push-miss-peers': the
%% nodes this node's scheduler trusts, trust.json). The peer proved it as this
%% node would, two misses `push-missing-confirm-ms' apart, so one peer read
%% stands in for two gateway lookups (a wallet that every node is sent notices
%% for is asked of a gateway once, not once per node). It is asked before the
%% gateways, as a gateway that is rate limited answers no miss at all. Only an
%% explicit `missing: true' counts: an error, a timeout or a body that is not
%% that answer (an HTML page at 200) is no proof, and the chain is read.
peer_proven_missing(Target, Opts) ->
    case hb_opts:get(<<"push-miss-peers">>, [], Opts) of
        Peers when is_list(Peers), Peers =/= [] ->
            AskOpts = Opts#{ http_client_connect_timeout => ?PEER_MISS_TIMEOUT_MS,
                             http_client_send_timeout => ?PEER_MISS_TIMEOUT_MS },
            lists:any(fun(Peer) -> peer_says_missing(Peer, Target, AskOpts) end, Peers);
        _ -> false
    end.

peer_says_missing(Peer, Target, Opts) ->
    try hb_http:get(hb_util:bin(Peer), <<"/~push@1.0/missing?id=", Target/binary>>, Opts) of
        {ok, Res} when is_map(Res) ->
            case hb_maps:get(<<"missing">>, Res, false, Opts) of
                true -> true;
                <<"true">> -> true;
                _ -> false
            end;
        _ -> false
    catch _:_ -> false
    end.

%% A miss is proven only by a second one at least `push-missing-confirm-ms'
%% after the first (every store in the chain asked both times: this node's
%% own, its peers', then two gateways). Until then it is a soft miss: the
%% target's entries wait and are looked up again, so a process spawned
%% moments ago, or a gateway wrongly empty, never loses a notice. Only a
%% proven miss is remembered (and durably): a wallet never becomes a process.
confirm_miss(Target, TTL, Opts) ->
    Confirm = hb_util:int(hb_opts:get(<<"push-missing-confirm-ms">>, ?DEFAULT_MISS_CONFIRM_MS, Opts)),
    Now = now_ms(),
    case soft_miss_since(Target) of
        _ when Confirm =< 0 ->
            % One miss proves it (`push-missing-confirm-ms' 0).
            forget_soft_miss(Target),
            remember_missing(Target, TTL, Opts),
            {error, not_found};
        undefined ->
            note_soft_miss(Target, Now),
            {error, {soft_miss, max(?FIRST_BACKOFF_MS, Confirm)}};
        At when Now - At >= Confirm ->
            forget_soft_miss(Target),
            remember_missing(Target, TTL, Opts),
            {error, not_found};
        At ->
            {error, {soft_miss, max(?FIRST_BACKOFF_MS, At + Confirm - Now)}}
    end.

soft_miss_since(Target) ->
    try ets:lookup(?SOFT_MISSES, Target) of
        [{_, At}] -> At;
        [] -> undefined
    catch error:badarg -> undefined
    end.

note_soft_miss(Target, Now) ->
    ensure_table(?SOFT_MISSES, set),
    ets:insert_new(?SOFT_MISSES, {Target, Now}),
    ok.

forget_soft_miss(Target) ->
    try ets:delete(?SOFT_MISSES, Target) catch error:badarg -> true end,
    ok.

%% A proven miss is also written to the delivery store, so a restart does not
%% look every wallet up again (each lookup a GraphQL query against a gateway's
%% rate limit): `missing/3' reads it back into the table on first use.
missing(Target, TTL, Opts) ->
    recently_missing(Target, TTL) orelse durably_missing(Target, TTL, Opts).

remember_missing(Target, TTL, Opts) ->
    remember_missing(Target, TTL),
    case ?IS_ID(Target) andalso store(Opts) of
        false -> ok;
        none -> ok;
        Store ->
            try lib_process_cache:blob_put(Store, missing_key(Target),
                    integer_to_binary(os:system_time(second)), Opts)
            catch _:_ -> ok
            end,
            ok
    end.

durably_missing(Target, TTL, Opts) when ?IS_ID(Target), is_integer(TTL), TTL > 0 ->
    case store(Opts) of
        none -> false;
        Store ->
            case catch lib_process_cache:blob_get(Store, missing_key(Target), Opts) of
                {ok, At} ->
                    Age = os:system_time(second) - binary_to_integer(At),
                    case Age < TTL of
                        true ->
                            % Back into the table, aged as it was.
                            remember_missing(Target, TTL),
                            ets:update_element(?MISSING_TARGETS, Target,
                                {2, erlang:monotonic_time(second) - max(0, Age)}),
                            true;
                        false -> false
                    end;
                _ -> false
            end
    end;
durably_missing(_, _, _) -> false.

missing_key(Target) -> <<"delivery-missing/", Target/binary>>.

forget_missing(Target) ->
    try ets:delete(?MISSING_TARGETS, Target) catch error:badarg -> true end,
    ok.

recently_missing(Target, TTL) when ?IS_ID(Target), is_integer(TTL), TTL > 0 ->
    try ets:lookup(?MISSING_TARGETS, Target) of
        [{Target, At}] -> erlang:monotonic_time(second) - At < TTL;
        [] -> false
    catch error:badarg -> false
    end;
recently_missing(_, _) -> false.

remember_missing(Target, TTL) when ?IS_ID(Target), is_integer(TTL), TTL > 0 ->
    ensure_missing_table(),
    Now = erlang:monotonic_time(second),
    try
        case ets:info(?MISSING_TARGETS, size) >= ?MISSING_TARGETS_MAX of
            true ->
                ets:select_delete(
                    ?MISSING_TARGETS,
                    [{{'_', '$1'}, [{'=<', '$1', Now - TTL}], [true]}]
                );
            false -> ok
        end,
        case ets:info(?MISSING_TARGETS, size) < ?MISSING_TARGETS_MAX of
            true -> ets:insert(?MISSING_TARGETS, {Target, Now});
            false -> ok
        end
    catch error:badarg -> ok
    end,
    ok;
remember_missing(_, _) -> ok.

ensure_missing_table() ->
    case ets:whereis(?MISSING_TARGETS) of
        undefined ->
            Alias = erlang:alias([reply]),
            {Owner, Mon} =
                spawn_monitor(
                    fun() ->
                        try ets:new(?MISSING_TARGETS, [named_table, public, set, {read_concurrency, true}]) of
                            _ ->
                                Alias ! {Alias, created},
                                receive after infinity -> ok end
                        catch error:badarg -> Alias ! {Alias, exists}
                        end
                    end
                ),
            receive
                {Alias, _} -> ok;
                {'DOWN', Mon, process, Owner, _} -> ok
            after 5000 -> ok
            end,
            erlang:unalias(Alias),
            erlang:demonitor(Mon, [flush]),
            receive {Alias, _} -> ok after 0 -> ok end,
            ok;
        _ -> ok
    end.

%%% Signing (moved from `dev_push').

%% @doc If the outbox message has a `resolve' path, evaluate it and schedule
%% the result, keeping the message's `target'.
maybe_evaluate_message(Message, Opts) ->
    case hb_ao:get(<<"resolve">>, Message, Opts) of
        not_found ->
            {ok, Message};
        ResolvePath ->
            % The entry is process output: none of its private keys reach the
            % request the node resolves for it.
            ReqMsg = hb_private:reset(maps:without([<<"target">>], Message)),
            ResolveOpts = Opts#{ <<"force-message">> => true },
            case hb_ao:resolve(ReqMsg#{ <<"path">> => ResolvePath }, ResolveOpts) of
                {ok, EvalRes} ->
                    {ok, EvalRes#{ <<"target">> => hb_ao:get(<<"target">>, Message, Opts) }};
                Err -> Err
            end
    end.

%% @doc Strip a target's hint, as a 307 resolves it.
normalize_message(MsgToPush, Opts) ->
    hb_ao:set(
        MsgToPush,
        #{ <<"target">> => target_id(MsgToPush, Opts) },
        Opts#{ <<"hashpath">> => ignore }
    ).

target_id(MsgToPush, Opts) ->
    case hb_ao:get(<<"target">>, MsgToPush, Opts) of
        not_found -> undefined;
        RawTarget -> extract(target, RawTarget)
    end.

extract(target, Raw) ->
    {Target, _} = split_target(Raw),
    Target.

split_target(RawTarget) ->
    case binary:split(RawTarget, [<<"?">>, <<"&">>]) of
        [Target, QStr] -> {Target, QStr};
        _ -> {RawTarget, <<>>}
    end.

%% @doc The base ID of a process: its uncommitted ID without its `authority'
%% and `scheduler' keys.
calculate_base_id(GivenProcess, Opts) ->
    Process =
        case hb_ao:get(<<"process">>, GivenProcess, Opts#{ <<"hashpath">> => ignore }) of
            not_found -> GivenProcess;
            Proc -> Proc
        end,
    BaseProcess =
        hb_ao:set(
            Process,
            #{
                <<"authority">> => unset,
                <<"scheduler">> => unset,
                <<"scheduler-location">> => unset
            },
            Opts#{ <<"hashpath">> => ignore }
        ),
    {ok, BaseID} =
        hb_ao:resolve(
            BaseProcess,
            #{ <<"path">> => <<"id">>, <<"committers">> => <<"none">> },
            Opts
        ),
    BaseID.

%% @doc Set the keys that tell the recipient where the message came from.
%% `from-slot' is the sender's slot whose computation emitted the message and
%% `from-outbox-key' its key in that slot's outbox, so (`from-process',
%% `from-slot', `from-outbox-key') names exactly one emitted message.
%% `from-entry' is that entry's ID as emitted, before these keys were added.
augment_message(Origin, ToSched, Opts) ->
    hb_message:uncommitted(
        hb_ao:set(
            ToSched,
            #{
                <<"data-protocol">> => <<"ao">>,
                <<"variant">> => <<"ao.N.1">>,
                <<"type">> => <<"Message">>,
                <<"from-process">> => maps:get(<<"process">>, Origin),
                <<"from-slot">> => maps:get(<<"from-slot">>, Origin),
                <<"from-outbox-key">> => maps:get(<<"from-outbox-key">>, Origin),
                <<"from-entry">> => maps:get(<<"from-entry">>, Origin),
                <<"from-uncommitted">> => maps:get(<<"from-uncommitted">>, Origin),
                <<"from-base">> => maps:get(<<"from-base">>, Origin),
                <<"from-scheduler">> => maps:get(<<"from-scheduler">>, Origin),
                <<"from-authority">> => maps:get(<<"from-authority">>, Origin)
            },
            Opts#{ <<"hashpath">> => ignore }
        )
    ).

%% @doc Apply the recipient's security policy to the message: its `policy',
%% else its `authority' (one committer or a comma separated list), else the
%% node's default wallet.
apply_security(Msg, TargetProcess, Codec, Opts) ->
    hb_message:paranoid_verify(push_result, hb_message:uncommitted(Msg), Opts),
    apply_security(policy, Msg, TargetProcess, Codec, Opts).
apply_security(policy, Msg, TargetProcess, Codec, Opts) ->
    case hb_ao:get(<<"policy">>, TargetProcess, not_found, Opts) of
        not_found -> apply_security(authority, Msg, TargetProcess, Codec, Opts);
        Policy ->
            case hb_ao:resolve(Policy, Opts) of
                {ok, PolicyOpts} ->
                    case hb_ao:get(<<"accept-committers">>, PolicyOpts, Opts) of
                        not_found ->
                            apply_security(authority, Msg, TargetProcess, Codec, Opts);
                        Committers ->
                            commit_result(Msg, Committers, Codec, Opts)
                    end;
                {error, _Error} ->
                    apply_security(authority, Msg, TargetProcess, Codec, Opts)
            end
    end;
apply_security(authority, Msg, TargetProcess, Codec, Opts) ->
    case hb_ao:get(<<"authority">>, TargetProcess, Opts) of
        not_found -> apply_security(default, Msg, TargetProcess, Codec, Opts);
        Authorities when is_list(Authorities) ->
            commit_result(
                Msg,
                [hb_committer:uri(A, Opts) || A <- Authorities],
                Codec,
                Opts
            );
        Authority ->
            commit_result(
                Msg,
                [ hb_committer:uri(A, Opts) || A <- hb_util:binary_to_strings(Authority) ],
                Codec,
                Opts
            )
    end;
apply_security(default, Msg, _TargetProcess, Codec, Opts) ->
    commit_result(Msg, [hb_opts:committer(Opts)], Codec, Opts).

commit_result(Msg, [], Codec, Opts) ->
    case hb_opts:get(push_always_sign, true, Opts) of
        true -> hb_message:commit(hb_message:uncommitted(Msg), Opts, Codec);
        false -> Msg
    end;
commit_result(Msg, Committers, Codec, Opts) ->
    Signed =
        lists:foldl(
            fun(Committer, Acc) ->
                case hb_opts:as(Committer, Opts) of
                    {ok, CommitterOpts} -> hb_message:commit(Acc, CommitterOpts, Codec);
                    {error, not_found} ->
                        ?event(push, {policy_warning, {unknown_committer, Committer}}, Opts),
                        Acc
                end
            end,
            hb_message:uncommitted(Msg),
            Committers
        ),
    case hb_message:signers(Signed, Opts) of
        [] -> commit_result(Msg, [], Codec, Opts);
        _ -> Signed
    end.

%% @doc Post a message to the scheduler a `location' names, following its
%% redirects. Used for a push's initial message, not for outbox entries.
remote_schedule_result(Location, SignedReq, Opts) ->
    {Node, RedirectPath} = parse_redirect(Location, Opts),
    Path =
        case find_type(SignedReq, Opts) of
            <<"Process">> -> <<"/schedule">>;
            _ -> RedirectPath
        end,
    case hb_http:post(Node, Path, hb_maps:without([<<"path">>], SignedReq, Opts), Opts) of
        {ok, Res} ->
            case hb_ao:get(<<"status">>, Res, 200, Opts) of
                200 -> {ok, Res};
                307 ->
                    remote_schedule_result(hb_ao:get(<<"location">>, Res, Opts), SignedReq, Opts)
            end;
        {error, Res} ->
            {error, Res}
    end.

find_type(Req, Opts) ->
    hb_ao:get_first([{Req, <<"type">>}, {Req, <<"body/type">>}], Opts).

%% @doc The node and path a scheduler's `location' gives. If
%% `hb_hostname:is_blocked/2' blocks its host, throw `blocked_host'.
parse_redirect(Location, Opts) ->
    case hb_hostname:is_blocked(Location, Opts) of
        true -> throw(blocked_host);
        false -> ok
    end,
    Parsed = uri_string:parse(Location),
    Node =
        uri_string:recompose(
            (hb_maps:remove(query, Parsed, Opts))#{ path => <<"/schedule">> }
        ),
    {Node, hb_maps:get(path, Parsed, undefined, Opts)}.

%%% Tests

classify_test() ->
    O = #{},
    L = fun(R) -> classify(R, local, O) end,
    Rm = fun(R) -> classify(R, remote, O) end,
    % Assigned: the receipt carries the slot as an integer, whatever the
    % scheduler spelled it as; a 200 with no slot is no receipt yet.
    ?assertEqual({assigned, 4}, L({ok, #{ <<"status">> => 200, <<"slot">> => 4 }})),
    ?assertEqual({assigned, 4}, L({ok, #{ <<"slot">> => 4 }})),
    ?assertEqual({assigned, 4}, Rm({ok, #{ <<"status">> => <<"200">>, <<"slot">> => <<"4">> }})),
    ?assertEqual(retry, L({ok, #{ <<"status">> => 200 }})),
    ?assertEqual(retry, Rm({ok, #{ <<"slot">> => <<"x">> }})),
    ?assertEqual(retry, Rm({ok, <<"an html page">>})),
    ?assertEqual({already, 3},
        Rm({error, #{ <<"status">> => 409, <<"slot">> => <<"3">>,
            <<"body">> => <<"Message already scheduled.">> }})),
    ?assertEqual({redirect, <<"http://x/y">>},
        L({ok, #{ <<"status">> => 307, <<"location">> => <<"http://x/y">> }})),
    ?assertEqual(retry, L({ok, #{ <<"status">> => 307 }})),
    ?assertEqual(downgrade, Rm({error, #{ <<"status">> => 422 }})),
    % Every +1 has one closing event (paralith-mono LEDGERS_V3.md 12.8 a3):
    % a status that cannot change by waiting finishes the entry, here or on
    % another node, and closes its gas chain's +1.
    [ ?assertEqual({terminal, S}, Where({error, #{ <<"status">> => S }}))
    || S <- [400, 401, 403, 405, 410, 413, 500, 501], Where <- [L, Rm] ],
    ?assertEqual({terminal, 404}, Rm({error, #{ <<"status">> => 404 }})),
    % Waiting can change these: retried.
    [ ?assertEqual(retry, Where({error, #{ <<"status">> => S }}))
    || S <- [402, 408, 425, 429, 502, 503, 504], Where <- [L, Rm] ],
    % This node's own scheduler answers 404 while it loads what it schedules.
    ?assertEqual(retry, L({error, #{ <<"status">> => 404,
        <<"body">> => <<"Cannot fully load message to schedule.">> }})),
    % A 429 names when to post again, as a 503 does.
    ?assertEqual({retry, 5000}, Rm({error, #{ <<"status">> => 429, <<"retry-after">> => <<"5">> }})),
    % A retired target is assigned nothing, here or on any node.
    ?assertEqual({terminal, 410}, L({error, #{ <<"status">> => 410, <<"body">> => <<"retired">> }})),
    ?assertEqual({terminal, 410}, Rm({error, #{ <<"status">> => 410, <<"body">> => <<"retired">> }})),
    ?assertEqual(retry, L({ok, #{ <<"status">> => 202, <<"slot">> => 1 }})),
    ?assertEqual(retry, L({error, timeout})),
    ?assertEqual(retry, Rm({error, scheduler_timeout})),
    ?assertEqual(retry, Rm({failure, econnrefused})),
    % A verifying door's 503 says when to post again, in seconds, as a
    % header does; a missing or unreadable one is an ordinary retry.
    ?assertEqual({retry, 30000},
        Rm({error, #{ <<"status">> => 503, <<"retry-after">> => <<"30">> }})),
    ?assertEqual({retry, 7000},
        L({error, #{ <<"status">> => 503, <<"retry-after">> => 7 }})),
    ?assertEqual(retry, Rm({error, #{ <<"status">> => 503 }})),
    ?assertEqual(retry, Rm({error, #{ <<"status">> => 503, <<"retry-after">> => <<"soon">> }})),
    ?assertEqual(delivery_retry, outcome_counter({retry, 30000})).

%% An entry told when to post again waits that long, within the backoff's
%% bounds, and an entry told nothing doubles from there.
told_backoff_test() ->
    Key = <<"1">>,
    State = #{ entries => #{ {3, Key} => #{} }, timers => gb_sets:new() },
    Delay = fun(S) -> maps:get(delay, maps:get({3, Key}, maps:get(entries, S))) end,
    ?assertEqual(30000, Delay(backoff(3, Key, 30000, State))),
    ?assertEqual(?FIRST_BACKOFF_MS, Delay(backoff(3, Key, 10, State))),
    ?assertEqual(?MAX_BACKOFF_MS, Delay(backoff(3, Key, 86400000, State))),
    ?assertEqual(60000, Delay(backoff(3, Key, backoff(3, Key, 30000, State)))).

%% @doc A caller waiting on a slot is answered once every entry left in it waits
%% only on a target lookup: those entries read `pending'. An entry still owed to
%% a known process keeps the caller waiting.
early_wake_answers_a_slot_left_with_lookups_test() ->
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Wallet = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Peer = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Delivered = #{ <<"status">> => <<"delivered">> },
    Opts = #{ <<"store">> => hb_test_utils:test_store(hb_store_lmdb) },
    State = fun(TargetState) ->
        #{ proc_id => ProcID, opts => Opts,
           slots => gb_trees:insert(5, #{ receipts => #{ <<"1">> => Delivered }, left => 1 }, gb_trees:empty()),
           entries => #{ {5, <<"debit-notice">>} => #{ target => Wallet } },
           targets => case TargetState of none -> #{}; _ -> #{ Wallet => TargetState } end }
    end,
    ensure_table(?WAITERS, ordered_set),
    Ref = make_ref(),
    ets:insert(?WAITERS, {{ProcID, 5, Ref}, self()}),
    ?assertEqual([5], waiting_slots(ProcID)),
    % Owed to a process it knows: no answer yet.
    early_wake(5, State({process, #{ <<"id">> => Peer }})),
    receive {delivered, Ref, _} -> erlang:error(answered_early) after 50 -> ok end,
    % Waiting only on its target's lookup: answered, that entry pending.
    early_wake(5, State({waiting, 2000})),
    receive
        {delivered, Ref, Receipts} ->
            ?assertEqual(Delivered, maps:get(<<"1">>, Receipts)),
            ?assertMatch(#{ <<"status">> := <<"pending">>, <<"reason">> := <<"target_lookup">> },
                maps:get(<<"debit-notice">>, Receipts))
    after 1000 -> erlang:error(not_answered)
    end,
    ?assertEqual([], waiting_slots(ProcID)),
    % A target not asked about yet, that this node does not hold, waits on its
    % lookup as well: answered too.
    Ref2 = make_ref(),
    ets:insert(?WAITERS, {{ProcID, 5, Ref2}, self()}),
    early_wake(5, State(none)),
    receive
        {delivered, Ref2, Receipts2} ->
            ?assertMatch(#{ <<"status">> := <<"pending">> }, maps:get(<<"debit-notice">>, Receipts2))
    after 1000 -> erlang:error(not_answered_unasked)
    end.

%% @doc A process this node schedules that sends to another node's process
%% joins the fingerprinted set (its windows are what that node verifies); one
%% another node schedules does not, and nothing joins on a node that does not
%% publish. The check runs once per source.
cross_node_sender_joins_test() ->
    Wallet = hb:wallet(),
    Store = hb_test_utils:test_store(hb_store_lmdb),
    Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store] },
    ok = hb_store:start([Store], #{}, Opts),
    Proc = fun(Scheduler) ->
        P = hb_message:commit(#{ <<"type">> => <<"Process">>, <<"device">> => <<"process@1.0">>,
            <<"scheduler">> => Scheduler, <<"nonce">> => hb_util:human_id(crypto:strong_rand_bytes(32)) },
            Opts, <<"httpsig@1.0">>),
        {ok, _} = hb_cache:write(P, Opts),
        hb_util:human_id(hb_message:id(P, all, Opts))
    end,
    % Asking the scheduler device to join a process answers `joined' true
    % only the first time: so a `false' proves the process had joined.
    JoinedNow = fun(ID) ->
        {ok, #{ <<"joined">> := J }} = hb_ao:raw(<<"scheduler@1.0">>, #{},
            #{ <<"path">> => <<"fingerprint-join">> },
            Opts#{ <<"scheduler-fingerprint-join">> => ID }),
        J
    end,
    Ours = Proc(hb_util:human_id(ar_wallet:to_address(Wallet))),
    Theirs = Proc(hb_util:human_id(crypto:strong_rand_bytes(32))),
    join_cross_node(Ours, Opts),
    ?assertNot(JoinedNow(Ours)),
    join_cross_node(Theirs, Opts),
    ?assert(JoinedNow(Theirs)),
    Silent = Proc(hb_util:human_id(ar_wallet:to_address(Wallet))),
    join_cross_node(Silent, Opts#{ <<"scheduler-publish-remote">> => false }),
    ?assert(JoinedNow(Silent)),
    % A request cannot name a process to join: no node option, no join.
    ?assertMatch({ok, #{ <<"joined">> := false }},
        hb_ao:raw(<<"scheduler@1.0">>, #{}, #{ <<"path">> => <<"fingerprint-join">>,
            <<"scheduler-fingerprint-join">> => Ours }, Opts)).

%% @doc Receipts stored before outbox_entries skipped `commitments' carry a

%% @doc Readers of one target at once make one gateway read between them, and
%% all get its answer; readers of different targets still read each.
concurrent_reads_share_one_lookup_test() ->
    Calls = counters:new(1, []),
    {ok, URL, Handle} = hb_mock_server:start([{"/graphql", gql,
        fun(_) ->
            counters:add(Calls, 1, 1),
            timer:sleep(300),
            {200, <<"{\"data\":{\"transactions\":{\"edges\":[]}}}">>}
        end}]),
    try
        Local = hb_test_utils:test_store(),
        hb_store:start(Local),
        % One miss proves it here (`push-missing-confirm-ms' 0): this test is
        % about sharing one read, not about confirming a miss.
        Opts = #{ <<"push-missing-confirm-ms">> => 0, <<"store">> => [Local,
            #{ <<"store-module">> => hb_store_gateway,
                <<"routes">> => [#{ <<"template">> => <<"/graphql">>,
                    <<"node">> => #{ <<"prefix">> => URL } }] }] },
        ReadAll =
            fun(IDs) ->
                Self = self(),
                [ spawn(fun() -> Self ! {read, ID, read_target(ID, Opts)} end) || ID <- IDs ],
                [ receive {read, ID, R} -> R after 10000 -> timeout end || ID <- IDs ]
            end,
        Wallet = hb_util:human_id(crypto:strong_rand_bytes(32)),
        ?assertEqual(lists:duplicate(5, {error, not_found}), ReadAll(lists:duplicate(5, Wallet))),
        ?assertEqual(1, counters:get(Calls, 1)),
        Others = [ hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, 3) ],
        ?assertEqual(lists:duplicate(3, {error, not_found}), ReadAll(Others)),
        ?assertEqual(4, counters:get(Calls, 1)),
        ?assertEqual([], ets:tab2list(?READING))
    after hb_mock_server:stop(Handle)
    end.
%% `no_target' receipt under that key; reading them drops it and keeps the rest.
stored_commitments_receipt_dropped_test() ->
    Store = hb_test_utils:test_store(hb_store_lmdb),
    Opts = #{ <<"store">> => Store },
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Delivered = #{ <<"status">> => <<"delivered">> },
    put_row(ProcID, <<"x">>, 7, #{ <<"1">> => Delivered,
        <<"commitments">> => #{ <<"status">> => <<"terminal">>, <<"reason">> => <<"no_target">> } },
        Store, Opts),
    ?assertEqual({ok, #{ <<"1">> => Delivered }}, receipts(ProcID, 7, Store, Opts)),
    ?assertEqual(not_found, receipts(ProcID, 8, Store, Opts)).

%% @doc A first miss is soft: a process that appears after it (spawned moments
%% ago, or indexed late) is still found, and its notice delivered. Only two
%% misses at least `push-missing-confirm-ms' apart prove a wallet.
%% @doc A key that signed a message the scheduler verified is settled with no
%% lookup at all: behind a gateway that cannot be reached (which would answer
%% unavailable if it were asked) and with a miss that would otherwise take
%% ten minutes to prove. A process's ID is never settled this way, even when
%% its spawn was signed and noted.
%% @doc A deliverer started from options that lack the node's `scheduler'
%% identity still knows the process is its own and signs its pushes with the
%% scheduling key, read from the node's key file, never with the node wallet.
scheduler_identity_from_key_file_test() ->
    Location = <<"cache-test-scheduler-key-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary, ".json">>,
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(),
              <<"scheduler-key-type">> => <<"ed25519">>,
              <<"scheduler-key-location">> => Location,
              <<"scheduler-default-commitment-spec">> => <<"ans104@1.0">> },
    try
        Sched = hb_util:human_id(ar_wallet:to_address(hb:scheduler_wallet(Opts))),
        Process = #{ <<"type">> => <<"Process">>, <<"scheduler">> => Sched },
        ?assertNot(lists:member(Sched, [hb_util:human_id(hb_opts:address(Opts))])),
        ?assert(is_scheduler(Process, Opts)),
        ?assertEqual(Sched, hb_util:human_id(hb_opts:address(sign_opts(Process, Opts))))
    after
        file:delete(Location)
    end.

%% ...and runs under it: the options a deliverer posts with can act as the
%% scheduling key, so a door on this node admits its pushes.
deliverer_posts_under_scheduler_identity_test() ->
    Location = <<"cache-test-scheduler-key-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary, ".json">>,
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(),
              <<"scheduler-key-type">> => <<"ed25519">>,
              <<"scheduler-key-location">> => Location,
              <<"scheduler-default-commitment-spec">> => <<"ans104@1.0">> },
    try
        Sched = hb_util:human_id(ar_wallet:to_address(hb:scheduler_wallet(Opts))),
        ?assertEqual({error, not_found}, hb_opts:as(Sched, Opts)),
        ?assertMatch({ok, _}, hb_opts:as(Sched, deliverer_opts(Opts)))
    after
        file:delete(Location)
    end.

signer_settles_without_lookup_test() ->
    Store = hb_test_utils:test_store(hb_store_lmdb),
    Gateway = #{ <<"store-module">> => hb_store_gateway,
        <<"node">> => <<"http://127.0.0.1:1">>, <<"node-type">> => <<"ao">> },
    Opts = #{ <<"store">> => [Store, Gateway], <<"priv-wallet">> => ar_wallet:new(),
        <<"push-missing-confirm-ms">> => 600000 },
    ok = hb_store:start([Store], #{}, Opts),
    W = ar_wallet:new(),
    Signer = hb_util:human_id(ar_wallet:to_address(W)),
    Unsigned = hb_util:human_id(crypto:strong_rand_bytes(32)),
    % Before it has signed anything: asked of the gateway, which is down.
    ?assertMatch({error, _}, read_target(Signer, Opts)),
    ?assertNotEqual({error, not_found}, read_target(Signer, Opts)),
    Spawn = hb_message:commit(#{ <<"type">> => <<"Process">>,
        <<"nonce">> => hb_util:human_id(crypto:strong_rand_bytes(32)) }, #{ <<"priv-wallet">> => W }),
    hb_signers:note(Spawn, Opts),
    ?assertEqual({error, not_found}, read_target(Signer, Opts)),
    ?assert(proven_missing(Signer, Opts)),
    % The spawn's own ID is a process, never a signer.
    ProcID = hb_util:human_id(hb_message:id(Spawn, all, Opts)),
    ?assertNot(hb_signers:known(ProcID, Opts)),
    ?assertNot(proven_missing(ProcID, Opts)),
    ?assertNotEqual({error, not_found}, read_target(ProcID, Opts)),
    ?assertNotEqual({error, not_found}, read_target(Unsigned, Opts)).

soft_miss_then_found_test() ->
    Store = hb_test_utils:test_store(hb_store_lmdb),
    Opts = #{ <<"store">> => [Store], <<"priv-wallet">> => ar_wallet:new(),
        <<"push-missing-confirm-ms">> => 200 },
    ok = hb_store:start([Store], #{}, Opts),
    Proc = hb_message:commit(#{ <<"type">> => <<"Process">>,
        <<"nonce">> => hb_util:human_id(crypto:strong_rand_bytes(32)) }, Opts, <<"httpsig@1.0">>),
    ID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
    ?assertMatch({error, {soft_miss, _}}, read_target(ID, Opts)),
    ?assertNot(missing(ID, 3600, Opts)),
    % It appears before the miss is proven: found, and nothing remembered.
    {ok, _} = hb_cache:write(Proc, Opts),
    ?assertMatch({ok, _}, read_target(ID, Opts)),
    ?assertEqual(undefined, soft_miss_since(ID)),
    % A wallet: still soft at once, proven only after the interval.
    Wallet = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertMatch({error, {soft_miss, _}}, read_target(Wallet, Opts)),
    ?assertMatch({error, {soft_miss, _}}, read_target(Wallet, Opts)),
    timer:sleep(250),
    ?assertEqual({error, not_found}, read_target(Wallet, Opts)),
    ?assert(missing(Wallet, 3600, Opts)).

%% @doc Notice-only targets are probed together (bench, 2026-12-13: 3,247
%% wallets sent Credit- and Debit-Notices, each looked up alone through the
%% gateway, four at a time, twice ten minutes apart: about four hours, and a
%% hello to a process queued behind them). One GraphQL query a probe: a signer
%% and a local process are answered without it; an ID the index lacks is a
%% soft miss, proven by the next probe after `push-missing-confirm-ms'; a
%% failed query leaves every one to retry, nothing proven.
probe_targets_batch_test() ->
    Store = hb_test_utils:test_store(hb_store_lmdb),
    {Gateway, Asked} = probe_stub(),
    Base = #{ <<"store">> => [Store], <<"priv-wallet">> => ar_wallet:new(),
        <<"push-missing-confirm-ms">> => 200,
        <<"routes">> => [#{ <<"template">> => <<"/graphql">>,
            <<"nodes">> => [#{ <<"prefix">> => Gateway, <<"opts">> => #{ <<"http-client">> => httpc } }] }] },
    ok = hb_store:start([Store], #{}, Base),
    Proc = hb_message:commit(#{ <<"type">> => <<"Process">>,
        <<"nonce">> => hb_util:human_id(crypto:strong_rand_bytes(32)) }, Base, <<"httpsig@1.0">>),
    P = hb_util:human_id(hb_message:id(Proc, all, Base)),
    {ok, _} = hb_cache:write(Proc, Base),
    SignerKey = ar_wallet:new(),
    Signer = hb_util:human_id(ar_wallet:to_address(SignerKey)),
    hb_signers:note(hb_message:commit(#{ <<"n">> => 1 }, Base#{ <<"priv-wallet">> => SignerKey },
        <<"ans104@1.0">>), Base),
    Wallets = [hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, 150)],
    Probe = fun(Ts) -> maps:from_list(probe_targets(Ts, Base)) end,
    First = Probe([P, Signer | Wallets]),
    ?assertMatch({ok, _}, maps:get(P, First)),
    ?assertEqual({error, not_found}, maps:get(Signer, First)),
    [?assertMatch({error, {soft_miss, _}}, maps:get(W, First)) || W <- Wallets],
    % One query for all 150 unknown (a deliverer sends at most 100 at once).
    ?assertEqual(1, Asked(post)),
    timer:sleep(250),
    Second = Probe(Wallets),
    [?assertEqual({error, not_found}, maps:get(W, Second)) || W <- Wallets],
    ?assertEqual(2, Asked(post)),
    [?assert(missing(W, 3600, Base)) || W <- Wallets],
    % A remembered miss is answered without the gateway.
    ?assertEqual(#{ hd(Wallets) => {error, recently_not_found} }, Probe([hd(Wallets)])),
    ?assertEqual(2, Asked(post)),
    % The index unreachable: nothing proven, all retried.
    Fresh = [hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, 3)],
    Down = Base#{ <<"routes">> => [#{ <<"template">> => <<"/graphql">>,
        <<"nodes">> => [#{ <<"prefix">> => <<"http://127.0.0.1:1">> }] }] },
    ?assertEqual([{T, {error, gateway_unavailable}} || T <- Fresh], probe_targets(Fresh, Down)),
    [?assertNot(missing(T, 3600, Base)) || T <- Fresh].

%% @doc Fail closed: a process the GraphQL index lacks but another source the
%% single lookup reads has (here a node read directly, as arweave.net is) is
%% found at the confirming probe, never proven missing; a wallet nowhere is.
probe_finds_what_only_the_old_sources_have_test() ->
    {Gateway, _} = probe_stub(),
    Holder = #{ <<"store">> => [hb_test_utils:test_store()], <<"priv-wallet">> => ar_wallet:new() },
    Node = hb_http_server:start_node(Holder),
    Proc = hb_message:commit(#{ <<"type">> => <<"Process">>,
        <<"nonce">> => hb_util:human_id(crypto:strong_rand_bytes(32)) }, Holder, <<"ans104@1.0">>),
    {ok, _} = hb_cache:write(Proc, Holder),
    P = hb_util:human_id(hb_message:id(Proc, signed, Holder)),
    Store = hb_test_utils:test_store(hb_store_lmdb),
    Opts = #{ <<"store">> => [Store, #{ <<"store-module">> => hb_store_remote_node, <<"node">> => Node,
            <<"local-store">> => [Store] }],
        <<"priv-wallet">> => ar_wallet:new(), <<"push-missing-confirm-ms">> => 200,
        <<"routes">> => [#{ <<"template">> => <<"/graphql">>,
            <<"nodes">> => [#{ <<"prefix">> => Gateway, <<"opts">> => #{ <<"http-client">> => httpc } }] }] },
    ok = hb_store:start([Store], #{}, Opts),
    Wallet = hb_util:human_id(crypto:strong_rand_bytes(32)),
    First = maps:from_list(probe_targets([P, Wallet], Opts)),
    ?assertMatch({error, {soft_miss, _}}, maps:get(P, First)),
    ?assertMatch({error, {soft_miss, _}}, maps:get(Wallet, First)),
    timer:sleep(250),
    Second = maps:from_list(probe_targets([P, Wallet], Opts)),
    ?assertMatch({ok, _}, maps:get(P, Second)),
    ?assertNot(missing(P, 3600, Opts)),
    ?assertEqual({error, not_found}, maps:get(Wallet, Second)).

%% Entries all notices are probed; a target with any other entry has its own
%% lane.
notice_lane_test() ->
    ?assert(notice(#{ <<"action">> => <<"Credit-Notice">> })),
    ?assert(notice(#{ <<"action">> => <<"debit-notice">> })),
    ?assertNot(notice(#{ <<"action">> => <<"Hello">> })),
    ?assertNot(notice(#{ <<"action">> => <<"Notice">> })),
    ?assertNot(notice(#{})),
    T = hb_util:human_id(crypto:strong_rand_bytes(32)),
    E = fun(N) -> #{ target => T, q => new, notice => N } end,
    St = fun(Es) -> #{ queues => #{ T => queue:from_list([K || {K, _} <- Es]) },
        entries => maps:from_list(Es) } end,
    ?assert(notice_only(T, St([{{1, <<"1">>}, E(true)}, {{2, <<"1">>}, E(true)}]))),
    ?assertNot(notice_only(T, St([{{1, <<"1">>}, E(true)}, {{2, <<"1">>}, E(false)}]))),
    ?assertNot(notice_only(T, St([]))).

%% A gateway whose GraphQL index holds nothing, counting what it is asked.
probe_stub() ->
    Count = ets:new(probe_stub, [public, set]),
    ets:insert(Count, {post, 0}),
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}, {packet, http_bin}]),
    {ok, Port} = inet:port(Listen),
    Body = hb_json:encode(#{ <<"data">> => #{ <<"transactions">> => #{ <<"edges">> => [] } } }),
    Serve =
        fun Loop() ->
            case gen_tcp:accept(Listen) of
                {ok, Socket} ->
                    {ok, {http_request, _, _, _}} = gen_tcp:recv(Socket, 0, 5000),
                    Len = probe_stub_headers(Socket, 0),
                    ok = inet:setopts(Socket, [{packet, raw}]),
                    _ = case Len of 0 -> ok; _ -> gen_tcp:recv(Socket, Len, 5000) end,
                    ets:update_counter(Count, post, 1),
                    gen_tcp:send(Socket, [<<"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n">>,
                        <<"content-length: ">>, integer_to_binary(byte_size(Body)),
                        <<"\r\nconnection: close\r\n\r\n">>, Body]),
                    gen_tcp:close(Socket),
                    Loop();
                {error, _} -> ok
            end
        end,
    Owner = spawn(fun() -> Serve() end),
    ok = gen_tcp:controlling_process(Listen, Owner),
    {<<"http://localhost:", (integer_to_binary(Port))/binary>>,
        fun(K) -> ets:lookup_element(Count, K, 2) end}.

probe_stub_headers(Socket, Len) ->
    case gen_tcp:recv(Socket, 0, 5000) of
        {ok, {http_header, _, 'Content-Length', _, V}} -> probe_stub_headers(Socket, binary_to_integer(V));
        {ok, http_eoh} -> Len;
        {ok, _} -> probe_stub_headers(Socket, Len)
    end.

%% @doc The drain of `HB_PROBE_DRAIN' wallets (e.g. 3247) through a real
%% gateway, as a bench node's stores reach it: one at a time, four in flight
%% (the per-target lane), against batched probes. Run only when asked; it
%% prints both first passes. Skipped otherwise.
probe_drain_measure_test_() ->
    % The module runs once per device that loads it: measure once.
    case os:getenv("HB_PROBE_DRAIN") =/= false andalso
            ets:whereis(probe_drain_measured) == undefined of
        false -> [];
        true ->
            ets:new(probe_drain_measured, [named_table, public]),
            N = list_to_integer(os:getenv("HB_PROBE_DRAIN")),
            {timeout, 7200, fun() -> probe_drain(N) end}
    end.
probe_drain(N) ->
    Store = hb_test_utils:test_store(hb_store_lmdb),
    Gw = #{ <<"store-module">> => hb_store_gateway, <<"local-store">> => [Store] },
    Opts = #{ <<"store">> => [Store,
            #{ <<"store-module">> => hb_store_remote_node, <<"node">> => <<"https://arweave.net">>,
                <<"local-store">> => [Store] },
            #{ <<"store-module">> => hb_store_arweave, <<"name">> => <<"cache-TEST/probe-arweave">>,
                <<"remote-index">> => <<"true">>, <<"arweave-node">> => <<"http://chain-1.arweave.xyz:1984">>,
                <<"index-store">> => [Store], <<"local-store">> => [Store] },
            Gw#{ <<"subindex">> => [#{ <<"name">> => <<"Data-Protocol">>, <<"value">> => <<"ao">> }] }, Gw],
        <<"http-gate-rates">> => #{ <<"arweave.net">> => 8, <<"turbo-gateway.com">> => 8,
            <<"ar-io.dev">> => 8, <<"ardrive.net">> => 8 },
        <<"push-missing-confirm-ms">> => 1,
        <<"priv-wallet">> => ar_wallet:new() },
    ok = hb_store:start([Store], #{}, Opts),
    Ids = fun(K) -> [hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, K)] end,
    Say = fun(F, A) -> io:format(user, "~nprobe drain: " ++ F ++ "~n", A) end,
    Sample = min(N, 20),
    Old = Ids(Sample),
    {Old1, _} = timer:tc(fun() -> bounded_map(fun(T) -> read_target(T, Opts) end, Old, ?LOOKUPS) end),
    Say("one by one, first pass: ~.1f s for ~p", [Old1 / 1.0e6, Sample]),
    timer:sleep(5),
    {Old2, _} = timer:tc(fun() -> bounded_map(fun(T) -> read_target(T, Opts) end, Old, ?LOOKUPS) end),
    Say("one by one, confirming pass: ~.1f s for ~p", [Old2 / 1.0e6, Sample]),
    New = Ids(N),
    {New1, _} = timer:tc(fun() -> [probe_targets(B, Opts) || B <- chunks(New, ?PROBE_BATCH)] end),
    Say("batched, first pass: ~.1f s for ~p", [New1 / 1.0e6, N]),
    timer:sleep(5),
    {New2, R2} = timer:tc(fun() -> lists:append([probe_targets(B, Opts) || B <- chunks(New, ?PROBE_BATCH)]) end),
    Proven = length([x || {_, {error, not_found}} <- R2]),
    Say("batched, confirming pass: ~.1f s for ~p (~p proven missing)", [New2 / 1.0e6, N, Proven]),
    Say("~p wallets: one by one ~.1f min of lookups, batched ~.1f min, each plus the confirm window",
        [N, (Old1 + Old2) / 1.0e6 / Sample * N / 60, (New1 + New2) / 1.0e6 / 60]).

chunks([], _) -> [];
chunks(L, N) when length(L) =< N -> [L];
chunks(L, N) -> {A, B} = lists:split(N, L), [A | chunks(B, N)].

%% @doc A proven miss outlives the in-memory table (a restart): read back from
%% the delivery store, aged as written; a stale one is not a miss.
durable_missing_target_test() ->
    Store = hb_test_utils:test_store(hb_store_lmdb),
    Opts = #{ <<"store">> => [Store] },
    ok = hb_store:start([Store], #{}, Opts),
    Wallet = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertNot(missing(Wallet, 600, Opts)),
    remember_missing(Wallet, 600, Opts),
    forget_missing(Wallet),
    ?assertNot(recently_missing(Wallet, 600)),
    ?assert(missing(Wallet, 600, Opts)),
    ?assert(recently_missing(Wallet, 600)),
    Old = hb_util:human_id(crypto:strong_rand_bytes(32)),
    lib_process_cache:blob_put(store(Opts), missing_key(Old),
        integer_to_binary(os:system_time(second) - 700), Opts),
    ?assertNot(missing(Old, 600, Opts)).

%% @doc An outbox entry that asks to be evaluated (`resolve') is process
%% output, and cannot hand the node private keys: here, a claim to the
%% scheduler's `on/schedule' hook that the message it schedules is a delivery
%% or came over HTTP. The hook sees it as the node's own (`local').
evaluated_entry_has_no_private_keys_test() ->
    application:ensure_all_started(hb),
    Self = self(),
    Hook =
        #{
            <<"device">> => #{
                schedule =>
                    fun(_, R, _) -> Self ! {source, maps:get(<<"source">>, R)}, {ok, R} end
            }
        },
    Wallet = ar_wallet:new(),
    Opts = #{
        <<"priv-wallet">> => Wallet,
        <<"store">> => [hb_test_utils:test_store()],
        <<"scheduler-publish-remote">> => false,
        <<"on">> => #{ <<"schedule">> => Hook }
    },
    Proc =
        hb_message:commit(
            #{
                <<"device">> => <<"scheduler@1.0">>,
                <<"type">> => <<"Process">>,
                <<"scheduler-location">> => hb_util:human_id(ar_wallet:to_address(Wallet)),
                <<"test-random-seed">> => rand:uniform(1 bsl 30)
            },
            Opts
        ),
    {ok, _} = hb_cache:write(Proc, Opts),
    ProcID = hb_message:id(Proc, all, Opts),
    {ok, _} =
        hb_ao:resolve(
            Proc,
            #{ <<"method">> => <<"POST">>, <<"path">> => <<"schedule">>, <<"body">> => Proc },
            Opts
        ),
    ?assertEqual(<<"local">>, receive {source, S0} -> S0 after 5000 -> none end),
    Msg =
        hb_message:commit(
            #{ <<"target">> => ProcID, <<"type">> => <<"Message">>, <<"n">> => <<"1">> },
            Opts
        ),
    Entry = #{
        <<"resolve">> => <<"/~scheduler@1.0/schedule">>,
        <<"method">> => <<"POST">>,
        <<"body">> => Msg,
        <<"target">> => ProcID,
        <<"priv">> => #{
            <<"schedule-source">> => <<"delivery">>,
            <<"from-process">> => <<"forged">>,
            <<"http-request">> => #{ <<"path">> => <<"/forged">> }
        }
    },
    ?assertMatch({ok, _}, maybe_evaluate_message(Entry, Opts)),
    ?assertEqual(<<"local">>, receive {source, S1} -> S1 after 5000 -> none end).

%% @doc An outbox message posted to a remote location passes the node's
%% `on/schedule' hook first, as a delivery that leaves this node, and is not
%% sent when refused. The refusal is a 402, which the deliverer retries.
departing_post_passes_hook_test() ->
    application:ensure_all_started(hb),
    Self = self(),
    Hook =
        #{
            <<"device">> => #{
                schedule =>
                    fun(_, R, _) -> Self ! {hook, R}, {error, #{ <<"status">> => 400 }} end
            }
        },
    Opts = #{ <<"on">> => #{ <<"schedule">> => Hook } },
    Target = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Signed =
        hb_message:commit(
            #{ <<"target">> => Target, <<"from-process">> => <<"sender">>, <<"n">> => <<"1">> },
            #{ <<"priv-wallet">> => ar_wallet:new() }
        ),
    Res = post_signed(undefined, Target, <<"http://127.0.0.1:1/x">>, Signed, Opts),
    ?assertMatch({error, #{ <<"status">> := 402 }}, Res),
    ?assertEqual(retry, classify(Res, remote, Opts)),
    receive
        {hook, R} ->
            ?assertMatch(
                #{ <<"source">> := <<"delivery">>, <<"remote">> := true,
                    <<"from-process">> := <<"sender">>, <<"process">> := Target },
                R
            )
    after 1000 -> error(no_hook)
    end.

remote_path_test() ->
    T = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Sched = <<"/", T/binary, "/schedule">>,
    ?assertEqual(Sched, remote_path(T, undefined, <<>>)),
    ?assertEqual(Sched, remote_path(T, undefined, <<"/">>)),
    ?assertEqual(Sched, remote_path(<<T/binary, "?hint=x">>, undefined, undefined)),
    ?assertEqual(<<"/schedule">>, remote_path(T, <<"Process">>, <<>>)),
    ?assertEqual(<<"/x">>, remote_path(T, undefined, <<"/x">>)),
    % A location record's URL has an empty path.
    #{ path := Bare } = uri_string:parse(<<"https://peer.example">>),
    ?assertEqual(Sched, remote_path(T, undefined, Bare)).

missing_target_memory_test() ->
    ID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertNot(recently_missing(ID, 600)),
    remember_missing(ID, 600),
    ?assert(recently_missing(ID, 600)),
    ?assertNot(recently_missing(ID, 0)),
    forget_missing(ID),
    ?assertNot(recently_missing(ID, 600)).

%% @doc Every delivery carries its sender's `from-base' (paralith-mono
%% LEDGERS_V3.md N1, hyper-token's `from-base'): the ID of the sender's
%% definition with `scheduler', `scheduler-location' and `authority'
%% removed, unsigned. The node sets it under the delivery's signature; one
%% the process wrote is replaced.
from_base_is_the_nodes_test() ->
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(),
        <<"store">> => [hb_test_utils:test_store()] },
    A = ledger_definition(hb_util:human_id(crypto:strong_rand_bytes(32))),
    Base = calculate_base_id(A, Opts),
    {ok, Expected} = hb_ao:resolve(
        maps:without([<<"scheduler">>, <<"scheduler-location">>, <<"authority">>],
            hb_message:uncommitted(A)),
        #{ <<"path">> => <<"id">>, <<"committers">> => <<"none">> }, Opts),
    ?assertEqual(Expected, Base),
    ProcID = hb_util:human_id(hb_message:id(A, all, Opts)),
    Origin = (origin(ProcID, A, Opts))#{ <<"from-slot">> => 3, <<"from-outbox-key">> => <<"1">>,
        <<"from-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)) },
    Out = augment_message(Origin,
        #{ <<"target">> => <<"t">>, <<"from-base">> => <<"forged">> }, Opts),
    ?assertEqual(Base, maps:get(<<"from-base">>, Out)).

%% @doc Two ledgers of the same code spawned on two nodes, each defined with
%% its own node as `scheduler', `scheduler-location' and `authority', share
%% one base: each node stamps the same `from-base' on its ledger's pushes,
%% so the two can open a channel (LEDGERS_V3.md 21.1).
from_base_is_shared_across_nodes_test() ->
    [NodeA, NodeB] = [ #{ <<"priv-wallet">> => ar_wallet:new(),
        <<"store">> => [hb_test_utils:test_store()] } || _ <- [1, 2] ],
    [LedgerA, LedgerB] =
        [ ledger_definition(hb_util:human_id(ar_wallet:to_address(
            hb_opts:get(priv_wallet, undefined, N)))) || N <- [NodeA, NodeB] ],
    ?assertNotEqual(hb_message:id(LedgerA, all, NodeA), hb_message:id(LedgerB, all, NodeB)),
    Stamp = fun(Ledger, Node) ->
        ProcID = hb_util:human_id(hb_message:id(Ledger, all, Node)),
        Origin = (origin(ProcID, Ledger, Node))#{ <<"from-slot">> => 1,
            <<"from-outbox-key">> => <<"1">>,
            <<"from-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)) },
        maps:get(<<"from-base">>,
            augment_message(Origin, #{ <<"target">> => <<"t">> }, Node))
    end,
    ?assertEqual(Stamp(LedgerA, NodeA), Stamp(LedgerB, NodeB)),
    % A ledger of other code does not share it.
    Other = (hb_message:uncommitted(ledger_definition(<<"x">>)))#{ <<"module">> => <<"other">> },
    ?assertNotEqual(Stamp(LedgerA, NodeA), calculate_base_id(Other, NodeA)).

ledger_definition(Node) ->
    hb_message:commit(#{ <<"type">> => <<"Process">>, <<"device">> => <<"process@1.0">>,
        <<"scheduler">> => Node, <<"scheduler-location">> => Node, <<"authority">> => Node,
        <<"module">> => <<"ledger-module">>, <<"token">> => <<"PUSD">> },
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>).

%% @doc The node's gas hook ending an entry's chain (`gas' `exhausted' or
%% `unpayable') is terminal wherever the entry was going; any other 402 is
%% retried.
gas_refusal_is_terminal_test() ->
    O = #{},
    [
        ?assertEqual({terminal, 402},
            classify({error, #{ <<"status">> => 402, <<"gas">> => G }}, Where, O))
    ||
        G <- [<<"exhausted">>, <<"unpayable">>], Where <- [local, remote]
    ],
    ?assertEqual(retry, classify({error, #{ <<"status">> => 402 }}, local, O)),
    ?assertEqual(retry,
        classify({error, #{ <<"status">> => 402, <<"gas">> => <<"other">> }}, remote, O)),
    % The target's node holds the hop until this node settles: retried,
    % never terminal, and said so (`lib_gas_chain:awaiting/2').
    ?assertEqual({awaiting, 15000},
        classify({error, #{ <<"status">> => 402, <<"gas">> => <<"awaiting-settlement">>,
            <<"retry-after">> => <<"15">> }}, remote, O)),
    ?assertEqual({awaiting, undefined},
        classify({error, #{ <<"status">> => 402, <<"gas">> => <<"awaiting-settlement">> }}, remote, O)),
    ?assertEqual(delivery_retry, outcome_counter({awaiting, 15000})).
