%%% @doc Publishes a process's schedule to Arweave: every assignment, and the
%%% message it carries, with separate posted and mined-confirmed progress.
%%%
%%% One uploader runs beside each scheduling server whose node publishes
%%% (`scheduler-publish-remote'). The server tells it each slot it confirms;
%%% the uploader reads that slot back from the scheduler's store and posts a
%%% window of slots as ONE signed archive item (see `prepare_window/6' for its
%%% shape): once `window-slots' slots are waiting, or the oldest has waited
%%% `latency-ms'. Signed windows are flushed before POST.
%%% `posted/<pid>' tracks bundler acceptance; `confirmed/<pid>' tracks only
%%% contiguous windows whose payloads and archive are mined to the configured
%%% depth. Legacy `uploaded/<pid>' is a replay target, never confirmation
%%% evidence. Pending windows are retried byte-for-byte after a timeout.
%%%
%%% Nothing here is on the scheduling path: the server only sends a message,
%%% so a slow or absent bundler slows nobody's assignment. A client asking for
%%% `remote_confirmation' is answered by the uploader, once its slot is up.
%%%
%%% Uploading costs the node's bundler credit, so only the processes the
%%% operator lists are archived. Anyone may schedule on a public node; nobody
%%% else's schedule is paid for. A process on `scheduler-upload-processes' is
%%% archived whole (every signed message, compressed); one on
%%% `scheduler-fingerprint-processes' only by the ID of each window's last
%%% assignment, which commits to every slot before it through the assignments'
%%% `base-hashpath' chain. Either lets another node's follower
%%% (`dev_scheduler_follower') verify the process; only the first lets anyone
%%% rebuild it from Arweave alone. Off both lists nothing is uploaded.
%%%
%%% A fingerprint window waits `scheduler-fingerprint-latency-ms' (default an
%%% hour) instead of `latency-ms': it pays the item fee for 32 bytes.
%%%
%%% The archived set is closed under "sends to". A follower checks every
%%% input of a process against its sender's own schedule
%%% (`dev_scheduler_follower', rule 3), so a sender this node schedules must
%%% be archived too: DAOs users launch on public send to the fingerprinted
%%% YAP token, and no list can name them in advance. A sender is the process
%%% an input was admitted from under `local' policy (`origin/2'): its
%%% scheduler is a key this node holds. It joins (`fingerprint-joined/<pid>')
%%% in the same write as the slot that carries its message
%%% (`dev_scheduler_server:commit/3'), and every uploader scans the slots
%%% assigned before it started, once (`swept/<pid>'), so every sender into
%%% a process's history joins with it. A joined process is archived as if on
%%% the fingerprint list, and its server, running or not, is told to start its
%%% uploader at once (`wake/2'). There is no cap: joining costs one scheduled
%%% message.
%%%
%%% Every process this node schedules and publishes for also has its spawn,
%%% and the module it names by ID, posted once as the signed items they
%%% are (`scheduler-upload-spawns', default true): an explorer such as Lunar
%%% opens a process by its ID on Arweave, whatever its schedule's mode. A
%%% spawn that is not an ANS-104 item cannot keep its ID there and is not
%%% posted. `uploaded-spawn/<id>' records each that was taken.
%%%
%%% A bundler that answers 402 (or `x-free-tier-exhausted') is unfunded: that
%%% is logged once as an error, `status/0' says so, and the uploader waits
%%% `scheduler-upload-unfunded-backoff-ms' (default 15 minutes) between tries
%%% instead of a minute; a `retry-after' is honoured.
%%%
%%% `scheduler-upload-url' is one target or an ordered list. `~bundler@1.0'
%%% makes the node its own bundler: each item goes to this node's
%%% `dev_bundler' in process, which posts it in an L1 bundle paid in AR by
%%% the node's own wallet (not the scheduler key that signs the item). Any
%%% other entry is a URL posted to whole: Turbo's `/v1/tx' as an octet
%%% stream, or another node's shared bundler (`.../~bundler@1.0/item') as
%%% `application/ans104'. A window goes to the first target that takes it: a
%%% refusal, a 402 or no answer hands it to the next at once. One that is
%%% still unconfirmed `scheduler-upload-retry-seconds' after it was taken is
%%% re-posted to the target after the one that took it, around the list. On
%%% the node's own bundler that clock waits while the window is queued and
%%% runs from when its bundle was last handed to Arweave; another node's
%%% bundler cannot be asked, so there the setting must cover that bundler's
%%% dispatch delay and mining. A bundler answers a window it holds as taken,
%%% so a repeat is never paid twice. `status/0' counts, per target, the bytes
%%% and posts it took and how many came to it as a fallback, and also counts
%%% the bytes taken, per mode, and their cost a day at
%%% `scheduler-upload-usd-per-gib' (default 47.29: Turbo by card, 2026-11-21).
%%%
%%% Format 2 (`Archive-Format: 2'), the only one written: tags `Process',
%%% `From-Slot', `To-Slot', `Last-Assignment' (the signed ID of slot
%%% `To-Slot''s assignment) and `Archive-Data'. `full': the data is the window's
%%% ANS-104 bundle (bodies, assignments, linked messages: exact signed bytes),
%%% zlib-compressed at level 9 (`Archive-Encoding: zlib'); `fingerprint': the
%%% data is the 32 raw bytes of `Last-Assignment'. Format 1 (no
%%% `Archive-Format') was an outer bundle of link-free items plus an
%%% uncompressed archive item; windows persisted in it still post and confirm.
-module(dev_scheduler_uploader).
-device_libraries([lib_process_cache]).
%% How long boot catch-up waits for the node's gas ledger (`resume/1').
-define(LEDGER_WAIT_MS, 600000).
-export([start/2, start/4, cursor/2, posted/2, allowed/2, mode/2, list_option/2]).
-export([origin/2, mark/2, wake/2, sweep/1]).
-export([archive_bundle/2, prepare_window/6, status/0, paid_by/1]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(FORMAT, 2).
%% `scheduler-upload-url' naming this node's own bundler.
-define(SELF_BUNDLER, <<"~bundler@1.0">>).
-define(DEFAULT_WINDOW_SLOTS, 1000).
%% Uncompressed bytes a full window may carry before it is cut (at least one
%% slot always goes).
-define(DEFAULT_WINDOW_BYTES, 8 * 1024 * 1024).
-define(DEFAULT_LATENCY_MS, 60000).
-define(MIN_BACKOFF, 1000).
-define(MAX_BACKOFF, 60000).
-define(DEFAULT_FINGERPRINT_LATENCY_MS, 3600000).
-define(DEFAULT_UNFUNDED_BACKOFF_MS, 900000).
-define(DEFAULT_USD_PER_GIB, 47.29).
-define(STATUS, {?MODULE, status}).
%% Slots scanned for their senders between two writes of `swept/<pid>'.
-define(CLOSE_BATCH, 1000).
%% The pause before a scan tries again a slot it could not read.
-define(SCAN_RETRY_MS, 60000).
%% Posted windows confirmed in one look at the gateway, at most.
-define(CONFIRM_WINDOWS, 200).
%% Seconds a block takes, about (`scheduler-upload-block-seconds'): a window
%% younger than `confirmations' of them is not asked about.
-define(BLOCK_SECONDS, 120).

%% @doc Start the uploader of `ProcID', linked to the caller, or `undefined'
%% for a process in no upload mode. `Opts' sign its windows; `NodeOpts' are
%% the node's, under which other processes' servers are found (`wake/2').
%% The slots up to `ScanTo' were assigned before it ran: they are scanned
%% for their senders once (`close/1'). `start/2' scans nothing.
start(ProcID, Opts) -> start(ProcID, -1, Opts, Opts).
start(ProcID, ScanTo, Opts0, NodeOpts) ->
    Opts =
        case lists:member(self, upload_targets(Opts0)) of
            true ->
                Opts0#{ <<"bundler-wallet">> =>
                    hb_opts:get(priv_wallet, hb:wallet(), NodeOpts) };
            false -> Opts0
        end,
    ok = upload_spawn(ProcID, Opts),
    case mode(ProcID, Opts) of
        none ->
            ?event(warning, {schedule_upload_skipped, {proc_id, ProcID},
                {reason, not_in_scheduler_upload_processes}}),
            undefined;
        Mode -> start_uploader(ProcID, Mode, ScanTo, Opts, NodeOpts)
    end.

%% @doc Whether this node pays to archive `ProcID' whole.
allowed(ProcID, Opts) -> mode(ProcID, Opts) =:= full.

%% @doc `full', `fingerprint' or `none': how this node archives `ProcID'
%% (`hb_archive:mode/2'). A process joins by `mark/2'.
mode(ProcID, Opts) -> hb_archive:mode(ProcID, Opts).

%% @doc Make `ProcID' join the archived set, unless it is in it already: one
%% row, written only the first time, and not flushed here (the server writes
%% it in the batch of the slot that made it join).
mark(ProcID, Opts) ->
    case mode(ProcID, Opts) of
        none -> hb_store:write(store(Opts), #{ joined_path(ProcID) => <<"fingerprint">> }, Opts);
        _ -> ok
    end.

%% @doc The process this node schedules that sent a message, or `none': its
%% admission (`dev_scheduler_admission:keys/2' of a request, or the `admit-*'
%% keys of a stored assignment) under `local' policy, which means the
%% sender's own definition names a key this node holds as its scheduler.
origin(Map, Opts) ->
    Get = fun(K) -> hb_maps:get(K, Map, not_found, Opts#{ <<"hashpath">> => ignore }) end,
    case {Get(<<"admit-policy">>), Get(<<"admit-process">>)} of
        {<<"local">>, D} when is_binary(D) -> hb_util:human_id(D);
        _ -> none
    end.

%% @doc Tell `ProcID''s server to start its uploader now, starting the server
%% from its stored definition if none runs: it joined, and a follower can
%% verify its inputs only once its windows are on Arweave. A server with an
%% uploader ignores this. `Opts' are the node's: the server's registered name
%% carries the node's address. A process that cannot be started is logged.
wake(ProcID, Opts) ->
    _ = woken(ProcID, Opts),
    ok.

%% `wake/2', and the server woken: `{ok, Server}', or `error'.
woken(ProcID, Opts) ->
    case woken_server(ProcID, Opts) of
        {ok, Server} ->
            Server ! fingerprint,
            {ok, Server};
        error -> error
    end.

%% `ProcID''s server, started from its stored definition if none runs.
woken_server(ProcID, Opts) ->
    try
        Server =
            case dev_scheduler_registry:find(ProcID, false, Opts) of
                Pid when is_pid(Pid) -> Pid;
                _ ->
                    {ok, Raw} = hb_cache:read(ProcID, Opts#{ <<"store">> => store(Opts) }),
                    {ok, Proc} = hb_message:with_only_committed(
                        hb_cache:ensure_all_loaded(Raw, Opts), Opts),
                    dev_scheduler_registry:find(ProcID, Proc, Opts)
            end,
        {ok, Server}
    catch Class:Reason ->
        ?event(warning, {fingerprint_wake_failed, {proc_id, ProcID},
            {class, Class}, {reason, Reason}}),
        error
    end.

%% @doc At boot, wake every joined process with a slot not confirmed on
%% Arweave yet; how many. A mark is durable before its wake, so a restart
%% between the two left the process without an uploader until something
%% scheduled on it, and its verifiers waiting. A joined process is woken
%% whatever woke it before: waking twice is nothing. `Opts' are the node's.
sweep(Opts) ->
    Joined =
        case hb_store:list(store(Opts),
                hb_path:to_binary([<<"~scheduler@1.0">>, <<"fingerprint-joined">>]), Opts) of
            {ok, IDs} -> [ ID || ID <- IDs, ?IS_ID(ID) ];
            _ -> []
        end,
    Owed =
        [ ID || ID <- Joined,
            {Latest, _} <- [dev_scheduler_cache:latest(ID, Opts)],
            cursor(ID, Opts) < Latest ],
    lists:foreach(fun(ID) -> wake(ID, Opts) end, Owed),
    _ = spawn(fun() -> resume(Opts) end),
    length(Owed).

%% @doc At boot (with `sweep/1'), every process this node schedules whose
%% next slot is assigned and not computed has its server told to compute to
%% its head (`dev_scheduler_server:compute_head/1'), through the process's
%% worker like any compute, at normal priority: every assigned slot is
%% computed and its outbox pushed with nobody reading the process. A node
%% killed between an assignment and its compute left the slot, and every
%% cross-node chain behind it, waiting for a reader. How many were told.
%%
%% It starts once the node's gas ledger is up (`ledger_up/1'): catch-up work
%% runs behind the requests the node serves, never ahead of the ledger every
%% write and delivery waits on (Paralith, 2026-12-10: no write admitted for
%% 18 minutes after each restart).
resume(Opts) ->
    ledger_up(Opts),
    resume_behind(Opts).

%% Wait, as long as `?LEDGER_WAIT_MS', for the node's gas ledger to run, when
%% the node runs chains. The ledger is found as the node loads it.
ledger_up(Opts) ->
    case hb_opts:get(gas_chain_mode, <<"off">>, Opts) of
        Off when Off == <<"off">>; Off == off -> ok;
        _ ->
            case catch hb_device_load:reference(<<"gas-ledger@1.0">>, Opts) of
                {ok, Ledger} when is_atom(Ledger) ->
                    ledger_up(Ledger, Opts, erlang:monotonic_time(millisecond) + ?LEDGER_WAIT_MS);
                _ -> ok
            end
    end.

ledger_up(Ledger, Opts, Deadline) ->
    case catch Ledger:node_instance(Opts) of
        I when is_map(I) -> ok;
        _ ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(1000), ledger_up(Ledger, Opts, Deadline);
                false -> ok
            end
    end.

resume_behind(Opts) ->
    Scheduled =
        case hb_store:list(store(Opts),
                hb_path:to_binary([<<"~scheduler@1.0">>, <<"assignments">>]), Opts) of
            {ok, IDs} -> [ ID || ID <- IDs, ?IS_ID(ID) ];
            _ -> []
        end,
    Behind = [ ID || ID <- Scheduled, not dev_scheduler_policy:retired(ID, Opts), behind(ID, Opts) ],
    lists:foreach(
        fun(ID) ->
            case woken_server(ID, Opts) of
                {ok, Server} -> Server ! compute_head;
                error -> ok
            end
        end,
        Behind),
    ?event(scheduling, {resumed_computes, {processes, length(Behind)}}),
    length(Behind).

%% Is the slot after the last one computed here assigned?
behind(ProcID, Opts) ->
    try
        Computed =
            case lib_process_cache:latest_slot(ProcID, Opts) of
                {ok, Slot} -> Slot;
                _ -> -1
            end,
        element(1, dev_scheduler_cache:read(ProcID, Computed + 1, Opts)) == ok
    catch _:_ -> false
    end.

%% @doc A list-valued node option as a list of binaries (`hb_util:list_option/2').
list_option(Value, Opts) -> hb_util:list_option(Value, Opts).

start_uploader(ProcID, Mode, ScanTo, Opts, NodeOpts) ->
    Int = fun(Key, Default) -> hb_util:int(hb_opts:get(Key, Default, Opts)) end,
    % Only the node's key differs from `Opts' where it matters (a server's
    % registered name): kept alone, not a second copy of the options.
    NodeWallet = hb_opts:get(priv_wallet, hb:wallet(), NodeOpts),
    spawn_link(
        fun() ->
            sweep_start(ProcID, ScanTo, Opts, NodeWallet),
            loop(#{
                id => ProcID,
                mode => Mode,
                opts => Opts,
                node_wallet => NodeWallet,
                cursor => posted(ProcID, Opts),
                confirmed => cursor(ProcID, Opts),
                target => read_cursor(ProcID, <<"uploaded">>, Opts),
                check_at => 0,
                waiting => [],
                % Slot => the keys of its body and assignment in
                % `hb_item_bytes', as the server sent them.
                kept => #{},
                backoff => ?MIN_BACKOFF,
                pending_since => undefined,
                window_slots =>
                    max(1, Int(scheduler_upload_window_slots, ?DEFAULT_WINDOW_SLOTS)),
                window_bytes => Int(scheduler_upload_window_bytes, ?DEFAULT_WINDOW_BYTES),
                latency =>
                    case Mode of
                        fingerprint ->
                            Int(scheduler_fingerprint_latency_ms,
                                ?DEFAULT_FINGERPRINT_LATENCY_MS);
                        full -> Int(scheduler_upload_latency_ms, ?DEFAULT_LATENCY_MS)
                    end
            })
        end
    ).

%% @doc The highest slot below which (and at which) every slot is confirmed,
%% or -1. The cold tier deletes no slot of an archived process above it.
cursor(ProcID, Opts) -> hb_archive:confirmed(ProcID, Opts).

%% @doc The contiguous range accepted by the bundler, without mining claims.
posted(ProcID, Opts) ->
    read_cursor(ProcID, <<"posted">>, Opts).

read_cursor(ProcID, Kind, Opts) ->
    Store = store(Opts),
    Req = #{ <<"read">> => progress_path(ProcID, Kind), <<"exact">> => true },
    case hb_store:read(Store, Req, Opts) of
        {ok, Slot} -> hb_util:int(Slot);
        _ -> -1
    end.

loop(State0) ->
    State = pending(confirm_window(take(State0, 0)), now_ms()),
    case due(State, now_ms()) of
        true -> loop(upload_window(State));
        false -> loop(take(answer(State), wake_after(State, now_ms())))
    end.

%% Scan the slots assigned before this uploader started for the processes
%% that sent them, and make each join, its server woken, before the cursor
%% moves past them: a crash scans them again, and joining twice is nothing.
%% The server marks the senders of every later slot itself.
%%
%% The scan is a process of its own, linked to the uploader, so reading a
%% process's history back from the share never holds up a window being
%% posted or confirmed. Its cursor never passes a slot it could not read
%% (one not durable yet, or a share that does not answer): it stops there and
%% tries again after `?SCAN_RETRY_MS'. A sender is missed only if its slot is
%% gone everywhere. The cursor is `swept/<pid>': `closed/<pid>' was written
%% by scans that skipped what they could not read, so every process is
%% scanned once more from its first slot.
sweep_start(ProcID, ScanTo, Opts, NodeWallet) ->
    Swept = read_cursor(ProcID, <<"swept">>, Opts),
    case Swept < ScanTo of
        true ->
            spawn_link(fun() ->
                process_flag(priority, low),
                sweep(ProcID, Swept, ScanTo, Opts, NodeWallet)
            end),
            ok;
        false -> ok
    end.

sweep(_ProcID, Swept, ScanTo, _Opts, _NodeWallet) when Swept >= ScanTo -> ok;
sweep(ProcID, Swept, ScanTo, Opts, NodeWallet) ->
    Last = min(ScanTo, Swept + ?CLOSE_BATCH),
    {Read, Origins} = origins(ProcID, Swept + 1, Last, Opts, []),
    Self = hb_util:human_id(ProcID),
    Senders = lists:usort([ D || D <- Origins, D =/= none, D =/= Self ]),
    join_senders(Senders, Opts, NodeWallet),
    case Read > Swept of
        true ->
            ok = hb_store:write(store(Opts),
                #{ progress_path(ProcID, <<"swept">>) => hb_util:bin(Read) }, Opts),
            ok = hb_store:flush(store(Opts), Opts);
        false -> ok
    end,
    case Read < Last of
        true -> timer:sleep(?SCAN_RETRY_MS);
        false -> ok
    end,
    sweep(ProcID, Read, ScanTo, Opts, NodeWallet).

%% Make the senders a scan found join, durably, then wake each one's server
%% and have its first window posted within the push flush window
%% (`scheduler-fingerprint-push-flush-ms', as `dev_scheduler:fingerprint_join'
%% does for the process a push waits on), not at the fingerprint latency: a
%% process joins because a node verifies what it sent, and that node's push
%% waits on its window. A hub that joined through a scan (its query a market's
%% slot) left every market push to Paralith 503 for the hour (Loan Wolf v4,
%% 2026-12-08).
join_senders([], _Opts, _NodeWallet) -> ok;
join_senders(Senders, Opts, NodeWallet) ->
    lists:foreach(fun(D) -> ok = mark(D, Opts) end, Senders),
    ok = hb_store:flush(store(Opts), Opts),
    Within = hb_util:int(hb_opts:get(<<"scheduler-fingerprint-push-flush-ms">>, 5000, Opts)),
    lists:foreach(
        fun(D) ->
            case woken(D, Opts#{ <<"priv-wallet">> => NodeWallet }) of
                {ok, Server} -> Server ! {fingerprint_flush, Within};
                _ -> ok
            end
        end,
        Senders).

%% The senders of slots `From' to `To', in order, up to the first slot that
%% cannot be read: `{LastRead, Origins}'.
origins(_ProcID, From, To, _Opts, Acc) when From > To -> {To, Acc};
origins(ProcID, From, To, Opts, Acc) ->
    case slot_origin(ProcID, From, Opts) of
        unreadable -> {From - 1, Acc};
        Origin -> origins(ProcID, From + 1, To, Opts, [Origin | Acc])
    end.

%% A slot's sender (`origin/2'), `none', or `unreadable'; `none' too for a
%% loss an operator recorded (`hb_archive:record_lost/4'). The uploader is not
%% a request: an old slot is read from the share as a `background' call
%% (`hb_store_cold'), which waits for its place and its file.
slot_origin(ProcID, Slot, Opts) ->
    case dev_scheduler_cache:read(ProcID, Slot, background(Opts)) of
        {ok, Assignment} -> origin(Assignment, Opts);
        not_found ->
            case hb_archive:lost(ProcID, Slot, Opts) of
                {ok, Evidence} ->
                    % A loss an operator recorded: said each time it is
                    % passed, and passed. Its sender, if any, is not known.
                    ?event(error, {closure_slot_lost, {proc_id, ProcID}, {slot, Slot},
                        {evidence, Evidence}}),
                    none;
                not_found ->
                    ?event(warning, {closure_slot_unreadable, {proc_id, ProcID}, {slot, Slot}}),
                    unreadable
            end
    end.

background(Opts) -> Opts#{ <<"cold-read">> => <<"background">> }.

%% Since when the oldest slot not posted yet has waited: set when one first
%% waits, kept while any does.
pending(State = #{ cursor := C, target := T }, _Now) when C >= T ->
    State#{ pending_since => undefined, flush_at => undefined };
pending(State = #{ pending_since := undefined }, Now) ->
    State#{ pending_since => Now };
pending(State, _Now) -> State.

%% A window goes up once it is full, its oldest slot has waited `latency', or a
%% push another node must verify asked for it (`flush_at', `{flush_within, Ms}'
%% from the server): a fingerprint window then costs one item per cross-node
%% push burst, not one per process an hour, and that push waits about a minute
%% instead of up to the latency.
due(#{ cursor := C, target := T }, _Now) when C >= T -> false;
due(#{ cursor := C, target := T, window_slots := Slots }, _Now) when T - C >= Slots -> true;
due(State = #{ pending_since := Since, latency := Latency }, Now) ->
    Now - Since >= Latency orelse
        case maps:get(flush_at, State, undefined) of
            At when is_integer(At) -> Now >= At;
            _ -> false
        end.

%% Wake for the next confirmation check or the next window, whichever is
%% first. Not `erlang:min/2' over `infinity': OTP's range analysis of it
%% folded `wake_after(...) =:= 3000' to false although the value was 3000.
wake_after(State = #{ confirmed := Confirmed, cursor := Cursor }, Now) ->
    Check = [ 1000 || Confirmed < Cursor ],
    Flush =
        case State of
            #{ pending_since := undefined } -> [];
            #{ pending_since := Since, latency := Latency } ->
                [max(0, Since + Latency - Now)] ++
                    [ max(0, At - Now) || At <- [maps:get(flush_at, State, undefined)], is_integer(At) ]
        end,
    case Check ++ Flush of
        [] -> infinity;
        Waits -> lists:min(Waits)
    end.

now_ms() -> erlang:monotonic_time(millisecond).

%% @doc Take every slot the server has sent, waiting up to `Timeout' for the
%% first. A slot may come with the keys its two items were kept under
%% (`hb_item_bytes'); at most two windows' worth are held, so a bundler that
%% is down costs reads of the store later, not memory now.
take(State, Timeout) ->
    receive
        {durable, Slot, Waiter} -> take(durable(State, Slot, Waiter, undefined), 0);
        {durable, Slot, Waiter, Keys} -> take(durable(State, Slot, Waiter, Keys), 0);
        {flush_within, Within} when is_integer(Within), Within >= 0 ->
            At = now_ms() + Within,
            take(State#{ flush_at => case maps:get(flush_at, State, undefined) of
                Prev when is_integer(Prev) -> min(Prev, At);
                _ -> At
            end }, 0)
    after Timeout -> State
    end.

durable(State = #{ target := Target, waiting := Waiting }, Slot, Waiter, Keys) ->
    Kept = maps:get(kept, State, #{}),
    State#{
        target => max(Target, Slot),
        waiting =>
            case Waiter of
                none -> Waiting;
                _ -> [{Slot, Waiter} | Waiting]
            end,
        kept =>
            case Keys =/= undefined
                    andalso map_size(Kept) < 2 * maps:get(window_slots, State, 1) of
                true -> Kept#{ Slot => Keys };
                false -> Kept
            end
    }.

%% @doc Post the next window, and move the cursor past it. If the bundler does
%% not take it, wait and try again.
upload_window(State = #{ id := ProcID, opts := Opts, cursor := Cursor,
        target := Target, backoff := Backoff, window_slots := Slots }) ->
    Last = min(Target, Cursor + Slots),
    case post_window(ProcID, Cursor + 1, Last, State) of
        {ok, PostedLast} ->
            ok = hb_store:write(
                store(Opts),
                #{ progress_path(ProcID, <<"posted">>) => hb_util:bin(PostedLast) },
                Opts
            ),
            ok = hb_store:flush(store(Opts), Opts),
            funded(true),
            State#{
                cursor => PostedLast,
                backoff => ?MIN_BACKOFF,
                kept => maps:filter(fun(S, _) -> S > PostedLast end,
                    maps:get(kept, State, #{}))
            };
        Error ->
            Wait = refused_wait(ProcID, Error, Backoff, Opts),
            ?event(warning,
                {schedule_upload_retrying,
                    {proc_id, ProcID},
                    {slot, Cursor + 1},
                    {reason, Error},
                    {backoff_ms, Wait}
                }
            ),
            timer:sleep(Wait),
            State#{ backoff => min(?MAX_BACKOFF, Backoff * 2) }
    end.

%% How long to wait after a refused post: the unfunded backoff when it was
%% for want of payment, else the backoff or the bundler's `retry-after'.
refused_wait(ID, Error, Backoff, Opts) ->
    case unfunded(Error) of
        true ->
            funded(false, ID, Error),
            hb_util:int(hb_opts:get(scheduler_upload_unfunded_backoff_ms,
                ?DEFAULT_UNFUNDED_BACKOFF_MS, Opts));
        false -> max(Backoff, retry_after_ms(Error))
    end.

%% @doc The uploads of this node: whether its bundler is funded (and since
%% when not), and per mode the bytes and posts it took since the node
%% started, with their rate and cost a day.
status() ->
    S = persistent_term:get(?STATUS, #{}),
    Days = max(1 / 24, (now_ms() - maps:get(started_ms, S, now_ms())) / 86400000),
    Price = maps:get(usd_per_gib, S, ?DEFAULT_USD_PER_GIB),
    Rate =
        fun(_, Counts = #{ bytes := B }) ->
            PerDay = B / Days,
            Counts#{ bytes_per_day => round(PerDay), usd_per_day => PerDay / (1 bsl 30) * Price }
        end,
    maps:merge(maps:with([unfunded_since, last_refusal], S),
        #{ funded => not maps:get(unfunded, S, false),
           posted => maps:map(Rate, maps:get(posted, S, #{})),
           processes => maps:map(Rate, maps:get(processes, S, #{})),
           targets => maps:map(fun(_, T = #{ bytes := B }) ->
                   T#{ bytes_per_day => round(B / Days) } end,
               maps:get(targets, S, #{})) }).

%% A post taken by `Target', and whether an earlier target refused it first:
%% per target, the bytes and posts it took and how many were fallbacks.
count_target(Target, Bytes, FellBack) ->
    Name = target_name(Target),
    status_update(fun(S) ->
        T = maps:get(targets, S, #{}),
        #{ bytes := B, posts := N, fallbacks := F } =
            maps:get(Name, T, #{ bytes => 0, posts => 0, fallbacks => 0 }),
        S#{ targets => T#{ Name => #{ bytes => B + Bytes, posts => N + 1,
            fallbacks => F + case FellBack of true -> 1; false -> 0 end } } }
    end).

status_update(Fun) ->
    S = persistent_term:get(?STATUS, #{ started_ms => now_ms() }),
    persistent_term:put(?STATUS, Fun(S)).

%% A post taken: its bytes, under its mode (`full', `fingerprint', `spawn')
%% and under the process it is for.
count_posted(Mode, ID, Bytes, Opts) ->
    Add =
        fun(Key, Table, Extra) ->
            #{ bytes := B, posts := N } = maps:get(Key, Table, #{ bytes => 0, posts => 0 }),
            Table#{ Key => Extra#{ bytes => B + Bytes, posts => N + 1 } }
        end,
    status_update(fun(S) ->
        S#{ usd_per_gib =>
                hb_opts:get(scheduler_upload_usd_per_gib, ?DEFAULT_USD_PER_GIB, Opts),
            posted => Add(Mode, maps:get(posted, S, #{}), #{}),
            processes => Add(hb_util:human_id(ID), maps:get(processes, S, #{}), #{ mode => Mode }) }
    end).

%% The bundler took a post: funded again, if it was not.
funded(true) ->
    case maps:get(unfunded, persistent_term:get(?STATUS, #{}), false) of
        true ->
            ?event(warning, {schedule_upload_funded_again}),
            status_update(fun(S) -> maps:without([unfunded_since], S#{ unfunded => false }) end);
        false -> ok
    end.

%% A refusal for want of payment: an error the first time, then quiet.
funded(false, ID, Error) ->
    case maps:get(unfunded, persistent_term:get(?STATUS, #{}), false) of
        true -> ok;
        false ->
            ?event(error, {schedule_upload_unfunded, {id, ID}, {refusal, Error}}),
            status_update(fun(S) ->
                S#{ unfunded => true, unfunded_since => now_ms(), last_refusal => Error }
            end)
    end.

%% @doc Whether a bundler refused for want of payment: 402, or Turbo's
%% `x-free-tier-exhausted' header.
unfunded({error, {402, _, _, _, _}}) -> true;
unfunded({error, {_Status, _URL, _Bytes, {headers, Headers}, _Body}}) ->
    lists:member({<<"x-free-tier-exhausted">>, <<"true">>},
        [ {string:lowercase(K), string:lowercase(V)} || {K, V} <- Headers ]);
unfunded(_) -> false.

%% A refusal's `retry-after' in milliseconds, or 0.
retry_after_ms({error, {_Status, _URL, _Bytes, {headers, Headers}, _Body}}) ->
    case [ V || {K, V} <- Headers, string:lowercase(K) =:= <<"retry-after">> ] of
        [V | _] -> try binary_to_integer(V) * 1000 catch _:_ -> 0 end;
        [] -> 0
    end;
retry_after_ms(_) -> 0.

%%% Spawns.

%% @doc Post `ProcID''s spawn, and the module it names by ID, as the signed
%% ANS-104 items they are, once, off the caller: a node that publishes
%% uploads them for every process it schedules.
upload_spawn(ProcID, Opts) ->
    case hb_opts:get(scheduler_upload_spawns, true, Opts) of
        false -> ok;
        _ ->
            _ = spawn(fun() ->
                case upload_item(ProcID, Opts) of
                    {ok, Msg} ->
                        case hb_maps:get(<<"module">>, Msg, undefined, Opts) of
                            Module when ?IS_ID(Module) -> upload_item(Module, Opts);
                            _ -> ok
                        end;
                    _ -> ok
                end
            end),
            ok
    end.

%% Post one stored message under its own ID, unless it was posted before:
%% `{ok, Msg}' when the message is stored here.
upload_item(ID0, Opts) ->
    ID = hb_util:human_id(ID0),
    Marker = hb_path:to_binary([<<"~scheduler@1.0">>, <<"uploaded-spawn">>, ID]),
    case hb_cache:read(ID, Opts) of
        {ok, Raw} ->
            Msg = hb_cache:ensure_all_loaded(Raw, Opts),
            Done = hb_store:read(store(Opts), #{ <<"read">> => Marker, <<"exact">> => true }, Opts),
            Signed = lists:member(<<"ans104@1.0">>, hb_message:commitment_devices(Msg, Opts)),
            case {Done, Signed} of
                {{ok, _}, _} -> ok;
                {_, false} -> ?event(warning, {spawn_not_uploaded, {id, ID}, {reason, not_ans104}});
                {_, true} ->
                    post_item(ID, ar_bundles:serialize(item(Msg, Opts)), Marker, ?MIN_BACKOFF, Opts)
            end,
            {ok, Msg};
        _ ->
            ?event(warning, {spawn_not_uploaded, {id, ID}, {reason, not_stored}}),
            not_found
    end.

post_item(ID, Serialized, Marker, Backoff, Opts) ->
    case post(Serialized, Opts) of
        {ok, _Target} ->
            count_posted(spawn, ID, byte_size(Serialized), Opts),
            funded(true),
            ok = hb_store:write(store(Opts), #{ Marker => <<"posted">> }, Opts),
            ok = hb_store:flush(store(Opts), Opts);
        Error ->
            Wait = refused_wait(ID, Error, Backoff, Opts),
            ?event(warning, {spawn_upload_retrying, {id, ID}, {reason, Error}, {backoff_ms, Wait}}),
            timer:sleep(Wait),
            post_item(ID, Serialized, Marker, min(?MAX_BACKOFF, Backoff * 2), Opts)
    end.

%% @doc Release clients only through the confirmed contiguous prefix.
answer(State = #{ confirmed := Cursor, waiting := Waiting }) ->
    {Done, Rest} = lists:partition(fun({S, _}) -> S =< Cursor end, Waiting),
    lists:foreach(
        fun({_, {Reply, Message, Assignment}}) ->
            Reply ! {scheduled, Message, Assignment}
        end,
        Done
    ),
    State#{ waiting => Rest }.

%% @doc Sign a window and post it: `{ok, LastSlot}', or the reason it was
%% not taken. One request carries the whole window, which keeps a busy node
%% under the bundler's request limit. A window already signed for `First'
%% (in either format) is posted again byte for byte.
post_window(ProcID, First, Max,
        State = #{ mode := Mode, window_bytes := Bytes, opts := Opts }) ->
    try
        Path = window_path(ProcID, First),
        {Last, Serialized} =
            case hb_store:read(store(Opts),
                    #{ <<"read">> => Path, <<"exact">> => true }, Opts) of
                {ok, Saved} -> saved_window(binary_to_term(Saved, [safe]));
                {error, not_found} ->
                    Prepared = prepare_window(ProcID, First, Max, Mode, Bytes,
                        maps:get(kept, State, #{}), Opts),
                    ok = hb_store:write(store(Opts),
                        #{ Path => term_to_binary(Prepared) }, Opts),
                    ok = hb_store:flush(store(Opts), Opts),
                    saved_window(Prepared);
                ReadError -> throw({upload_window_read_failed, ReadError})
            end,
        case post(Serialized, Opts) of
            {ok, Target} ->
                ok = mark_posted(ProcID, First, Target, Opts),
                count_posted(Mode, ProcID, byte_size(Serialized), Opts),
                {ok, Last};
            Error -> Error
        end
    catch Class:Reason -> {error, {Class, Reason}}
    end.

%% A persisted window as `{LastSlot, Bytes}': format 2 is tagged, format 1
%% (written before compression) is the bare pair.
saved_window({?FORMAT, Last, Bytes}) -> {Last, Bytes};
saved_window({Last, Bytes}) -> {Last, Bytes}.

%% @doc Freeze the signed bytes and slot range before the first POST. Retries
%% reuse this record even when the scheduling head advances or the node restarts.
%%
%% One item signed by the node, found by its `Process', `From-Slot' and
%% `To-Slot' tags and carrying no link (`ao:<id>'), which a bundler would
%% refuse to take unresolved. In a full window every message the window links
%% to that this node holds (a process's module, say) goes in with it, so the
%% schedule can be rebuilt from Arweave alone. The item's ID is not
%% reproducible (RSA-PSS signatures are salted); its data is, for the same
%% window. `Kept' (slot => keys) names the slots whose items the node kept:
%% those are not read from the store at all.
prepare_window(ProcID, First, Max, Mode, MaxBytes, Opts) ->
    prepare_window(ProcID, First, Max, Mode, MaxBytes, #{}, Opts).
prepare_window(ProcID, First, Max, Mode, MaxBytes, Kept, Opts) ->
    {LastAssignmentID, Items, LastSlot} =
        case Mode of
            full -> read_window(ProcID, First, Max, MaxBytes, Kept, Opts);
            fingerprint ->
                {_, LastAssignment} = read_slot(ProcID, Max, Opts),
                {hb_message:id(LastAssignment, signed, Opts), [], Max}
        end,
    LastID = hb_util:human_id(LastAssignmentID),
    Tags = [
        {<<"Data-Protocol">>, <<"ao-schedule-archive">>},
        {<<"Archive-Format">>, integer_to_binary(?FORMAT)},
        {<<"Process">>, hb_util:human_id(ProcID)},
        {<<"From-Slot">>, hb_util:bin(First)},
        {<<"To-Slot">>, hb_util:bin(LastSlot)},
        {<<"Last-Assignment">>, LastID}
    ],
    % The window is built: the bytes the node kept of its items are done with.
    ok = hb_item_bytes:forget(Items),
    Item =
        case Mode of
            full ->
                sign(compress(bundle_data(Items ++ linked(Items, Opts))),
                    Tags ++ [
                        {<<"Archive-Data">>, <<"full">>},
                        {<<"Archive-Encoding">>, <<"zlib">>},
                        {<<"Content-Type">>, <<"application/octet-stream">>}
                    ],
                    Opts);
            fingerprint ->
                sign(hb_util:native_id(LastID),
                    Tags ++ [{<<"Archive-Data">>, <<"fingerprint">>}], Opts)
        end,
    {?FORMAT, LastSlot, ar_bundles:serialize(Item)}.

%% The slots `First'..`Max' as `{LastAssignmentID, Items, LastSlot}': the
%% items bodies first then assignments (format 1's order), cut before the
%% slot that would take the window past `MaxBytes' uncompressed; the first
%% slot always goes.
read_window(ProcID, First, Max, MaxBytes, Kept, Opts) ->
    read_window(ProcID, First, Max, MaxBytes, Kept, Opts, 0, []).
read_window(_ProcID, Slot, Max, _MaxBytes, _Kept, _Opts, _Size, Acc) when Slot > Max ->
    window_items(Slot - 1, Acc);
read_window(ProcID, Slot, Max, MaxBytes, Kept, Opts, Size, Acc) ->
    {AssignmentID, BodyItem, AssignmentItem} = slot_items(ProcID, Slot, Kept, Opts),
    Next = Size + byte_size(ar_bundles:serialize(BodyItem))
        + byte_size(ar_bundles:serialize(AssignmentItem)),
    case Acc =/= [] andalso Next > MaxBytes of
        true -> window_items(Slot - 1, Acc);
        false ->
            read_window(ProcID, Slot + 1, Max, MaxBytes, Kept, Opts, Next,
                [{AssignmentID, BodyItem, AssignmentItem} | Acc])
    end.

window_items(LastSlot, Reversed = [{LastID, _, _} | _]) ->
    Slots = lists:reverse(Reversed),
    {LastID, [ B || {_, B, _} <- Slots ] ++ [ A || {_, _, A} <- Slots ], LastSlot}.

%% A slot's assignment ID and its two items: the kept bytes of both, when the
%% server named them and the node still has them (an ANS-104 assignment's ID
%% is its item's), or else the slot as the store holds it.
slot_items(ProcID, Slot, Kept, Opts) ->
    case maps:get(Slot, Kept, undefined) of
        {BodyKey, AssignmentKey} ->
            case {hb_item_bytes:by_key(BodyKey), hb_item_bytes:by_key(AssignmentKey)} of
                {{ok, Body}, {ok, Assignment}} ->
                    {Assignment#tx.id, Body, Assignment};
                _ -> stored_items(ProcID, Slot, Opts)
            end;
        undefined -> stored_items(ProcID, Slot, Opts)
    end.

stored_items(ProcID, Slot, Opts) ->
    {Body, Assignment} = read_slot(ProcID, Slot, Opts),
    {hb_message:id(Assignment, signed, Opts),
        kept_item(Body, Opts), kept_item(Assignment, Opts)}.

%% Deterministic for the same input and zlib build: level 9, zlib framing.
compress(Data) ->
    Z = zlib:open(),
    try
        ok = zlib:deflateInit(Z, 9, deflated, 15, 9, default),
        Out = iolist_to_binary(zlib:deflate(Z, Data, finish)),
        ok = zlib:deflateEnd(Z),
        Out
    after zlib:close(Z)
    end.

%% @doc The ANS-104 bundle of signed items a format 2 `full' archive carries,
%% from its tags and data; `{error, Why}' for a window that carries none.
%% Format 1 data is already that bundle. For offline readers: the follower
%% needs only the tags.
archive_bundle(Tags, Data) ->
    Get = fun(Name) -> proplists:get_value(Name, Tags) end,
    case {Get(<<"Archive-Format">>), Get(<<"Archive-Data">>), Get(<<"Archive-Encoding">>)} of
        {undefined, _, _} -> {ok, Data};
        {<<"2">>, <<"full">>, <<"zlib">>} -> {ok, zlib:uncompress(Data)};
        {<<"2">>, <<"fingerprint">>, _} -> {error, fingerprint_only};
        Other -> {error, {unknown_archive_format, Other}}
    end.

%% @doc The IDs an item names by link.
links(#tx{ tags = Tags }) ->
    [ ID || {_, <<"ao:", ID/binary>>} <- Tags, byte_size(ID) == 43 ].

%% @doc Every message the items link to, and those link to, that is not among
%% them and that this node holds.
linked(Items, Opts) ->
    Have = lists:flatmap(fun held/1, Items),
    linked(lists:usort(lists:flatmap(fun links/1, Items)) -- Have, Have, Opts).

%% @doc The IDs an item stands for: its own, and the message it carries if the
%% node wrapped one. A process signed with `httpsig@1.0' rides in a wrapper with
%% an ID of its own, and its assignment links to it by the message's ID: without
%% the second, the process went up twice in every first window.
held(I = #tx{ tags = Tags }) ->
    [hb_util:human_id(I#tx.id) | [ ID || {<<"Message-Id">>, ID} <- Tags ]].
linked([], _Have, _Opts) -> [];
linked([ID | IDs], Have, Opts) ->
    case lists:member(ID, Have) of
        true -> linked(IDs, Have, Opts);
        false ->
            case hb_cache:read(ID, Opts) of
                {ok, Msg} ->
                    Item = item(hb_cache:ensure_all_loaded(Msg, Opts), Opts),
                    [Item | linked(IDs ++ links(Item), [ID | Have], Opts)];
                _ -> linked(IDs, [ID | Have], Opts)
            end
    end.

read_slot(ProcID, Slot, Opts) ->
    case dev_scheduler_cache:read(ProcID, Slot, background(Opts)) of
        {ok, Assignment} ->
            {hb_maps:get(<<"body">>, Assignment, #{}, Opts), Assignment};
        not_found -> throw({assignment_not_found, Slot})
    end.

bundle_data(Items) ->
    {undefined, Data} = ar_bundles:serialize_bundle(list, Items, false),
    Data.

sign(Data, Tags, Opts) ->
    ar_bundles:sign_item(
        #tx{ format = ans104, data = Data, data_size = byte_size(Data), tags = Tags },
        hb_opts:get(priv_wallet, hb:wallet(), Opts)
    ).

%% @doc A message as the item the node kept the signed bytes of
%% (`hb_item_bytes'), or else as `item/2' builds it from the store.
kept_item(Msg, Opts) ->
    case hb_item_bytes:lookup(Msg, Opts) of
        {ok, Item} -> Item;
        not_found -> item(Msg, Opts)
    end.

%% @doc A message as an Arweave item. A message signed as an ANS-104 item is
%% that item, its own ID and signature: only that commitment is taken, since a
%% message read back from the store also carries an unsigned `httpsig@1.0'
%% one. Any other message (signed with `httpsig@1.0', as a process's pushes and
%% the deploy tooling's writes are) cannot be an item of its own, so the node
%% signs an item that carries it whole, commitments and all, as JSON: tagged
%% with its ID, and verifiable by anyone who decodes it.
item(Msg, Opts) ->
    Device = <<"ans104@1.0">>,
    case lists:member(Device, hb_message:commitment_devices(Msg, Opts)) of
        true ->
            hb_message:convert(
                hb_message:with_commitments(
                    #{ <<"commitment-device">> => Device }, Msg, Opts),
                Device,
                <<"structured@1.0">>,
                Opts
            );
        false ->
            sign(
                hb_message:convert(Msg, <<"json@1.0">>, <<"structured@1.0">>, Opts),
                [
                    {<<"Content-Type">>, <<"application/json">>},
                    {<<"Message-Id">>, hb_message:id(Msg, signed, Opts)}
                ],
                Opts
            )
    end.

%% @doc Post a signed item to the first upload target that takes it:
%% `{ok, Target}' (its place in `upload_targets/1'), or the first target's
%% refusal when none does. A refused, unreachable or unfunded target hands
%% the item to the next one at once, so one bundler's outage or empty
%% balance stalls nothing while another remains.
post(Serialized, Opts) -> post(Serialized, 0, Opts).

%% Starting at `From', around the list: a re-post after a pending timeout
%% starts after the target that last took the window.
post(Serialized, From, Opts) ->
    Targets = upload_targets(Opts),
    N = length(Targets),
    post_each([ (From + I) rem N || I <- lists:seq(0, N - 1) ], Targets,
        Serialized, undefined, Opts).

post_each([], _Targets, _Serialized, FirstError, _Opts) -> FirstError;
post_each([I | Rest], Targets, Serialized, FirstError, Opts) ->
    Target = lists:nth(I + 1, Targets),
    case post_to(Target, Serialized, Opts) of
        ok ->
            count_target(Target, byte_size(Serialized), FirstError =/= undefined),
            {ok, I};
        Error ->
            Rest =/= [] andalso
                ?event(warning, {schedule_upload_falling_back,
                    {refused_by, target_name(Target)}, {reason, Error}}),
            post_each(Rest, Targets, Serialized,
                case FirstError of undefined -> Error; _ -> FirstError end, Opts)
    end.

post_to(self, Serialized, Opts) -> bundle(Serialized, Opts);
post_to(URL, Serialized, Opts) ->
    PaidBy = [ {"x-paid-by", hb_util:list(Payer)} || Payer <- paid_by(Opts) ],
    case hb_http_gate:httpc_request(
            post,
            {URL, PaidBy, content_type(URL), Serialized},
            [{timeout, 60000}],
            [{body_format, binary}],
            Opts) of
        {ok, {{_, Status, _}, _, _}} when Status >= 200, Status < 300 -> ok;
        {ok, {{_, Status, _}, Headers, Body}} ->
            {error,
                {Status,
                    {url, hb_util:bin(URL)},
                    {bytes, byte_size(Serialized)},
                    {headers,
                        [ {hb_util:bin(K), hb_util:bin(V)}
                        || {K, V} <- Headers, logged_header(K) ]},
                    {body, binary:part(Body, 0, min(1024, byte_size(Body)))}
                }
            };
        Error -> Error
    end.

%% A HyperBEAM device path (`/~bundler@1.0/item' on another node) decodes its
%% body by content type, and a raw item is `application/ans104'; a
%% Turbo-style bundler takes the same bytes as an octet stream.
content_type(URL) ->
    case string:find(URL, "/~") of
        nomatch -> "application/octet-stream";
        _ -> "application/ans104"
    end.

%% @doc The addresses whose Turbo credit pays for an item this uploader signs
%% (`scheduler-upload-paid-by': one address, a list, or comma-separated; the
%% scheduling server sets the node's own key's address by default), sent as
%% one `x-paid-by' header each. Turbo spends the credit those payers shared
%% with the signer (a credit-share approval the payer signs first, Turbo's
%% `x-approve-payment'), then the signer's own. The signer itself is left
%% out: it pays as it always did.
paid_by(Opts) ->
    Signer =
        case hb_opts:get(priv_wallet, undefined, Opts) of
            undefined -> undefined;
            Wallet -> hb_util:human_id(ar_wallet:to_address(Wallet))
        end,
    [ Payer
    || Payer <- list_option(hb_opts:get(scheduler_upload_paid_by, [], Opts), Opts),
        ?IS_ID(Payer), Payer =/= Signer ].

%% @doc Where a window is posted, in order: `scheduler-upload-url' as one
%% target, a list, or comma-separated, each `~bundler@1.0' (`self': this
%% node's own bundler) or a URL posted to whole; or, with none, the
%% `bundler-ans104' node's `/tx'. A Turbo-style bundler takes items at
%% `/v1/tx', which no `bundler-ans104' base can name.
upload_targets(Opts) ->
    case hb_opts:get(scheduler_upload_url, not_found, Opts) of
        not_found ->
            [hb_util:list(hb_opts:get(bundler_ans104, no_bundler, Opts)) ++ "/tx"];
        URLs ->
            [ case URL of ?SELF_BUNDLER -> self; _ -> hb_util:list(URL) end
            || URL <- list_option(URLs, Opts) ]
    end.

target_name(self) -> ?SELF_BUNDLER;
target_name(URL) -> hb_util:bin(URL).

%% Queue a signed item on this node's own bundler. It answers an item it
%% already holds as taken, so a window posted again is never bundled twice.
%% A refusal reads as a bundler's.
bundle(Serialized, Opts) ->
    BOpts = bundler_opts(Opts),
    Item = ar_bundles:deserialize(Serialized),
    Msg = hb_message:convert(Item, <<"structured@1.0">>, <<"ans104@1.0">>, BOpts),
    case (bundler(BOpts)):queue_local(Msg, BOpts) of
        {ok, _} -> ok;
        {error, Refusal = #{ <<"status">> := Status }} ->
            {error, {Status, {url, ?SELF_BUNDLER},
                {bytes, byte_size(Serialized)}, {headers, []},
                {body, hb_util:bin(maps:get(<<"details">>, Refusal, <<>>))}}};
        Error -> Error
    end.

%% The options the node's bundler runs under: the node's own wallet signs and
%% pays for each L1 bundle (unless `bundler-key-location' names another),
%% not the scheduler key that signs the items. The wallet leaves
%% `bundler-wallet': under a key of its own it reached the bundler's requests,
%% whose views of the options crashed on its key bytes (2026-12-03).
bundler_opts(Opts) ->
    (maps:remove(<<"bundler-wallet">>, Opts))#{
        <<"priv-wallet">> => maps:get(<<"bundler-wallet">>, Opts)
    }.

%% The module of this node's `bundler@1.0': a device of its own, reached by
%% its reference, never by its source module's name.
bundler(Opts) ->
    {ok, Bundler} = hb_device_load:reference(<<"bundler@1.0">>, Opts),
    Bundler.

%% When a pending window's re-post clock started: when it was last posted,
%% or, on this node's own bundler, when the bundle carrying it was last
%% handed to Arweave (posted, then seeded), if later; `held' while it waits
%% in the queue, which the bundler empties on its own dispatch timer. A
%% bundle that never seeds (its wallet out of AR, say) runs out the clock
%% and the window goes to the next target. Another node's bundler cannot be
%% asked, so the clock runs from the post: `scheduler-upload-retry-seconds'
%% must cover its dispatch delay and mining.
pending_since(Bytes, PostedAt, self, Opts) ->
    ID = hb_util:human_id((ar_bundles:deserialize_item_wrapper(Bytes))#tx.id),
    BOpts = bundler_opts(Opts),
    case (bundler(BOpts)):item_state(ID, BOpts) of
        queued -> held;
        {posted, At} -> max(PostedAt, At);
        {complete, At} -> max(PostedAt, At);
        not_found -> PostedAt
    end;
pending_since(_Bytes, PostedAt, _Target, _Opts) -> PostedAt.


%% @doc The response headers that say why a bundler refused a window.
logged_header(Name) ->
    Lower = string:lowercase(Name),
    lists:member(Lower, ["retry-after", "content-type", "reason", "status"])
        orelse lists:prefix("x-", Lower).

store(Opts) -> hb_archive:store(Opts).

progress_path(ProcID, Kind) -> hb_archive:progress_path(ProcID, Kind).

joined_path(ProcID) -> hb_archive:joined_path(ProcID).

window_path(ProcID, First) ->
    hb_path:to_binary([<<"~scheduler@1.0">>, <<"upload-windows">>,
        hb_util:human_id(ProcID), hb_util:bin(First)]).

%% A window taken: when, and by which target (its place in
%% `upload_targets/1'), so a re-post starts after that one.
mark_posted(ProcID, First, Target, Opts) ->
    ok = hb_store:write(store(Opts),
        #{ posted_at_path(ProcID, First) =>
               integer_to_binary(erlang:system_time(second)),
           posted_to_path(ProcID, First) => integer_to_binary(Target) }, Opts),
    hb_store:flush(store(Opts), Opts).

posted_at_path(ProcID, First) ->
    hb_path:to_binary([<<"~scheduler@1.0">>, <<"upload-posted-at">>,
        hb_util:human_id(ProcID), hb_util:bin(First)]).

posted_to_path(ProcID, First) ->
    hb_path:to_binary([<<"~scheduler@1.0">>, <<"upload-posted-to">>,
        hb_util:human_id(ProcID), hb_util:bin(First)]).

%% @doc Confirm the posted windows from the next one on, as far as they are
%% contiguously mined: up to `?CONFIRM_WINDOWS' windows in one look at the
%% gateway (its height, and one query per 100 IDs), so a backlog confirms as
%% fast as Arweave mines it instead of a window per poll. Later windows keep
%% posting while mining is pending. Gateway failures leave the confirmed
%% cursor intact.
confirm_window(State = #{confirmed := C, cursor := P}) when C >= P -> State;
confirm_window(State = #{check_at := At}) ->
    case erlang:system_time(millisecond) >= At of
        false -> State;
        true -> check_window(State)
    end.

check_window(State = #{id := ProcID, opts := Opts, confirmed := C, cursor := P}) ->
    Next = State#{check_at => erlang:system_time(millisecond) +
        hb_opts:get(scheduler_upload_poll_ms, 30000, Opts)},
    {Confirmed, Pending} =
        try confirm_windows(ProcID, posted_windows(ProcID, C + 1, P, ?CONFIRM_WINDOWS, Opts), C, Opts)
        catch Class:Reason ->
            ?event(warning, {schedule_confirmation_retrying, ProcID, Class, Reason}),
            {C, []}
        end,
    try
        case Pending of
            [{First, _, _, Bytes} | _] -> retry_pending(ProcID, First, Bytes, Opts);
            [] -> ok
        end
    catch RClass:RReason ->
        ?event(warning, {schedule_repost_retrying, ProcID, RClass, RReason})
    end,
    case Confirmed of
        C -> Next;
        Last ->
            ok = hb_store:write(store(Opts),
                #{progress_path(ProcID, <<"confirmed">>) => hb_util:bin(Last)}, Opts),
            ok = hb_store:flush(store(Opts), Opts),
            answer(Next#{confirmed => Last, check_at =>
                case Pending of [] -> 0; _ -> maps:get(check_at, Next) end})
    end.

%% `{Confirmed, Pending}': the last slot of the windows of `Windows' mined to
%% depth, in order, from `C', and the windows from the first that is not on.
%% One window is asked about at a time, and what was confirmed before a
%% window whose lookup fails is kept: every window's IDs used to go in one
%% look, so a batch with IDs the gateway had not indexed yet (arweave.net
%% answers those in 30 s and more, with a 504) failed the whole look, and no
%% window was confirmed, however long mined (Paralith and public, 2026-12-13:
%% `confirmed' at -1, and every slot held on local disk). A window posted too
%% recently to be mined to depth is not asked about.
confirm_windows(ProcID, Windows, C, Opts) ->
    Depth = hb_opts:get(scheduler_upload_confirmations, 3, Opts),
    true = is_integer(Depth) andalso Depth >= 1,
    confirm_windows(ProcID, Windows, C, Depth, undefined, Opts).

confirm_windows(_ProcID, [], Confirmed, _Depth, _Height, _Opts) -> {Confirmed, []};
confirm_windows(ProcID, All = [{First, Last, IDs, _} | Rest], Confirmed, Depth, Height, Opts) ->
    case young(ProcID, First, Depth, Opts) of
        true -> {Confirmed, All};
        false ->
            Looked =
                try
                    H = case Height of undefined -> height(Opts); _ -> Height end,
                    Mined = mined(IDs, H, Depth, Opts),
                    {H, lists:all(fun(ID) -> lists:member(ID, Mined) end, IDs)}
                catch Class:Reason ->
                    ?event(warning, {schedule_confirmation_retrying, ProcID, First, Class, Reason}),
                    failed
                end,
            case Looked of
                {H1, true} -> confirm_windows(ProcID, Rest, Last, Depth, H1, Opts);
                _ -> {Confirmed, All}
            end
    end.

%% Whether the window from `First' was posted less than `Depth' blocks ago:
%% it cannot be mined to depth yet. One with no record of its post is old.
young(ProcID, First, Depth, Opts) ->
    case hb_store:read(store(Opts),
            #{<<"read">> => posted_at_path(ProcID, First), <<"exact">> => true}, Opts) of
        {ok, At} ->
            erlang:system_time(second) - hb_util:int(At) <
                Depth * hb_util:int(hb_opts:get(<<"scheduler-upload-block-seconds">>,
                    ?BLOCK_SECONDS, Opts));
        _ -> false
    end.

%% The persisted windows from slot `First' on, in order, up to `Posted' and
%% at most `N': `[{First, Last, IDs, Bytes}]'.
posted_windows(_ProcID, First, Posted, N, _Opts) when First > Posted; N =< 0 -> [];
posted_windows(ProcID, First, Posted, N, Opts) ->
    case hb_store:read(store(Opts),
            #{<<"read">> => window_path(ProcID, First), <<"exact">> => true}, Opts) of
        {ok, Saved} ->
            Record = binary_to_term(Saved, [safe]),
            {Last, Bytes} = saved_window(Record),
            [{First, Last, posted_ids(Record), Bytes}
                | posted_windows(ProcID, Last + 1, Posted, N - 1, Opts)];
        _ -> []
    end.

%% The items a persisted window must have mined: the archive item itself in
%% format 2; every item of the outer bundle in format 1.
posted_ids({?FORMAT, _Last, Bytes}) ->
    [hb_util:human_id((ar_bundles:deserialize_item_wrapper(Bytes))#tx.id)];
posted_ids({_Last, Bytes}) ->
    Bundle = ar_bundles:deserialize_item_wrapper(Bytes),
    lists:usort([hb_util:human_id(I#tx.id) || I <- items(Bundle#tx.data)]).

%% @doc Repost the identical persisted bundle after the pending timeout.
retry_pending(ProcID, First, Bytes, Opts) ->
    Read = fun(Path) ->
        case hb_store:read(store(Opts),
                #{<<"read">> => Path, <<"exact">> => true}, Opts) of
            {ok, Value} -> hb_util:int(Value);
            {error, not_found} -> 0
        end
    end,
    PostedAt = Read(posted_at_path(ProcID, First)),
    Targets = upload_targets(Opts),
    To = Read(posted_to_path(ProcID, First)) rem length(Targets),
    Since = pending_since(Bytes, PostedAt, lists:nth(To + 1, Targets), Opts),
    case Since =/= held andalso erlang:system_time(second) - Since >=
            hb_opts:get(scheduler_upload_retry_seconds, 1800, Opts) of
        true ->
            case post(Bytes, To + 1, Opts) of
                {ok, Target} -> mark_posted(ProcID, First, Target, Opts);
                Error -> ?event(warning, {schedule_repost_failed, ProcID, First, Error})
            end;
        false -> ok
    end.

%% @doc The IDs of `IDs' mined to the configured depth: every top-level item
%% of a window must be, the archive and separately published payloads alike.
%% Inclusion is confirmation one.
mined([], _Height, _Depth, _Opts) -> [];
mined(IDs, Height, Depth, Opts) ->
    mined_batches(IDs, Height, Depth, gateway(Opts), Opts).

%% The gateway's height, asked once per check.
height(Opts) ->
    {ok, {{_, 200, _}, _, HeightBody}} = hb_http_gate:httpc_request(get,
        {gateway(Opts) ++ "/height", []}, [{timeout, 15000}], [{body_format, binary}],
        Opts),
    binary_to_integer(string:trim(HeightBody)).

gateway(Opts) ->
    hb_util:list(hb_opts:get(scheduler_upload_gateway, <<"https://arweave.net">>, Opts)).

mined_batches([], _Height, _Depth, _Gateway, _Opts) -> [];
mined_batches(IDs, Height, Depth, Gateway, Opts) ->
    {Batch, Rest} = lists:split(min(100, length(IDs)), IDs),
    Query = <<"query($ids:[ID!]){transactions(ids:$ids,first:100){edges{node{id block{height}}}}}">>,
    Body = hb_json:encode(#{<<"query">> => Query,
        <<"variables">> => #{<<"ids">> => Batch}}),
    {ok, {{_, 200, _}, _, Response}} = hb_http_gate:httpc_request(post,
        {Gateway ++ "/graphql", [], "application/json", Body},
        [{timeout, 15000}], [{body_format, binary}], Opts),
    #{<<"data">> := #{<<"transactions">> := #{<<"edges">> := Edges}}} =
        hb_json:decode(Response),
    found(Edges, Height, Depth) ++ mined_batches(Rest, Height, Depth, Gateway, Opts).

%% The IDs of `Edges' mined at least `Depth' blocks deep at `Height'.
found(Edges, Height, Depth) ->
    [ID || #{<<"node">> := #{<<"id">> := ID,
        <<"block">> := #{<<"height">> := H}}} <- Edges,
        is_integer(H), H >= 0, Height - H + 1 >= Depth].

%%% Tests

confirmation_coverage_test() ->
    Edge = fun(ID, Block) ->
        #{<<"node">> => #{<<"id">> => ID, <<"block">> => Block}}
    end,
    A = Edge(<<"archive">>, #{<<"height">> => 98}),
    B = Edge(<<"body">>, #{<<"height">> => 98}),
    IDs = [<<"archive">>, <<"body">>],
    % A window is confirmed when every one of its items is found mined.
    WindowConfirmed = fun(Want, Edges, Height, Depth) ->
        lists:all(fun(ID) -> lists:member(ID, found(Edges, Height, Depth)) end, Want)
    end,
    ?assert(WindowConfirmed(IDs, [A, B], 100, 3)),
    ?assertNot(WindowConfirmed(IDs, [A, B], 99, 3)),
    ?assertNot(WindowConfirmed(IDs, [A], 100, 3)),
    ?assertNot(WindowConfirmed(IDs, [A, A], 100, 3)),
    ?assertNot(WindowConfirmed(IDs, [A, Edge(<<"body">>, null)], 100, 3)),
    ?assertNot(WindowConfirmed(IDs,
        [A, Edge(<<"body">>, #{<<"height">> => 101})], 100, 3)).

%% @doc A check confirms every posted window that is mined, in order, one
%% window's IDs at a time, with one look at the gateway's height, and stops
%% at the first that is not: a backlog confirms as fast as Arweave mines it.
batched_confirmation_test_() ->
    {timeout, 60, fun() ->
        {Gateway, GatewayPID} = stub_gateway(self()),
        {ProcID, Opts, IDs} = confirm_fixture(Gateway, [{0, 9}, {10, 19}, {20, 29}], 3600),
        Self = self(),
        spawn_link(fun() -> Self ! {checked, check(ProcID, Opts, -1, 29)} end),
        gateway_reply(<<"100">>),
        gateway_reply(edges(lists:sublist(IDs, 1, 1), 98)),
        gateway_reply(edges(lists:sublist(IDs, 2, 1), 98)),
        gateway_reply(edges([], 98)),
        State = receive {checked, S} -> S after 10000 -> error(no_check) end,
        ?assertEqual(19, maps:get(confirmed, State)),
        ?assertEqual(19, cursor(ProcID, Opts)),
        receive {gateway_request, _} -> error(extra_gateway_request) after 300 -> ok end,
        stop_stub(GatewayPID)
    end}.

%% @doc A lookup that fails (an absent ID's batch: arweave.net answers it
%% with a 504 after 30 s; here, an error body) keeps every window confirmed before it, and the
%% next check resumes from there, from the persisted point.
failed_lookup_keeps_progress_test_() ->
    {timeout, 60, fun() ->
        {Gateway, GatewayPID} = stub_gateway(self()),
        {ProcID, Opts, IDs} = confirm_fixture(Gateway, [{0, 9}, {10, 19}, {20, 29}], 3600),
        Self = self(),
        spawn_link(fun() -> Self ! {checked, check(ProcID, Opts, -1, 29)} end),
        gateway_reply(<<"100">>),
        gateway_reply(edges(lists:sublist(IDs, 1, 1), 98)),
        gateway_reply(edges(lists:sublist(IDs, 2, 1), 98)),
        % The lookup fails. (A 504, as arweave.net gives, would also put this
        % test host in the HTTP gate's backoff for the tests after it.)
        gateway_reply(<<"{\"errors\":[{\"message\":\"timeout\"}]}">>),
        State = receive {checked, S} -> S after 10000 -> error(no_check) end,
        ?assertEqual(19, maps:get(confirmed, State)),
        ?assertEqual(19, hb_archive:confirmed(ProcID, Opts)),
        stop_stub(GatewayPID),
        % Resumed from the persisted point, as a restarted server would be:
        % only the third window is asked about.
        {Gateway2, GatewayPID2} = stub_gateway(self()),
        Opts2 = Opts#{ <<"scheduler-upload-gateway">> => Gateway2 },
        From = hb_archive:confirmed(ProcID, Opts2),
        spawn_link(fun() -> Self ! {checked, check(ProcID, Opts2, From, 29)} end),
        gateway_reply(<<"100">>),
        gateway_reply(edges(lists:sublist(IDs, 3, 1), 98)),
        State2 = receive {checked, S2} -> S2 after 10000 -> error(no_check) end,
        ?assertEqual(29, maps:get(confirmed, State2)),
        ?assertEqual(29, hb_archive:confirmed(ProcID, Opts2)),
        receive {gateway_request, _} -> error(extra_gateway_request) after 300 -> ok end,
        stop_stub(GatewayPID2)
    end}.

%% @doc A window posted too recently to be mined to depth is not asked
%% about: a check with only such windows asks the gateway nothing.
young_window_is_not_queried_test_() ->
    {timeout, 60, fun() ->
        {Gateway, GatewayPID} = stub_gateway(self()),
        {ProcID, Opts, _IDs} = confirm_fixture(Gateway, [{0, 9}], 0),
        State = check(ProcID, Opts, -1, 9),
        ?assertEqual(-1, maps:get(confirmed, State)),
        receive {gateway_request, _} -> error(young_window_queried) after 300 -> ok end,
        stop_stub(GatewayPID)
    end}.

%% Windows of a fresh process, each one item, posted `Age' seconds ago.
confirm_fixture(Gateway, Windows, Age) ->
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    % Never re-posted here: a re-post marks the window posted now.
    Opts = #{ <<"store">> => [hb_test_utils:test_store()], <<"priv-wallet">> => hb:wallet(),
        <<"scheduler-upload-gateway">> => Gateway,
        <<"scheduler-upload-retry-seconds">> => 86400 },
    IDs =
        [ begin
              Msg = hb_message:commit(#{ <<"data">> => hb_util:bin(First) }, Opts, <<"ans104@1.0">>),
              Bytes = ar_bundles:serialize(item(Msg, Opts)),
              ok = hb_store:write(store(Opts), #{
                  window_path(ProcID, First) => term_to_binary({?FORMAT, Last, Bytes}),
                  posted_at_path(ProcID, First) =>
                      integer_to_binary(erlang:system_time(second) - Age)
              }, Opts),
              hd(posted_ids({?FORMAT, Last, Bytes}))
          end
        || {First, Last} <- Windows ],
    {ProcID, Opts, IDs}.

check(ProcID, Opts, Confirmed, Cursor) ->
    check_window(#{ id => ProcID, opts => Opts, confirmed => Confirmed,
        cursor => Cursor, waiting => [], check_at => 0 }).

edges(IDs, Height) ->
    hb_json:encode(#{ <<"data">> => #{ <<"transactions">> => #{ <<"edges">> =>
        [ #{ <<"node">> => #{ <<"id">> => ID, <<"block">> => #{ <<"height">> => Height } } }
        || ID <- IDs ] } } }).

stop_stub(Pid) ->
    unlink(Pid),
    exit(Pid, kill).

%% @doc With no bundler the cursor stays where it is, and a bundler that
%% refuses (429) is asked again. Once one takes it, the window goes up as one
%% signed format 2 item: every slot's message then its assignment, exact
%% signed bytes, compressed, tagged with the last assignment's ID; the cursor
%% reaches the last slot and the waiting client is answered once that one
%% item is mined.
retries_until_bundler_answers_test_() ->
    {timeout, 120, fun retries_until_bundler_answers/0}.
retries_until_bundler_answers() ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(Listen),
    ok = gen_tcp:close(Listen),
    Self = self(),
    {Gateway, GatewayPID} = stub_gateway(Self),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{
        <<"store">> => [hb_test_utils:test_store()],
        <<"priv-wallet">> => hb:wallet(),
        <<"scheduler-upload-gateway">> => Gateway,
        <<"scheduler-upload-block-seconds">> => 0,
        <<"scheduler-upload-poll-ms">> => 10,
        <<"scheduler-upload-retry-seconds">> => 0,
        <<"scheduler-upload-processes">> => [ProcID],
        <<"scheduler-upload-latency-ms">> => 0,
        <<"bundler-ans104">> =>
            <<"http://localhost:", (integer_to_binary(Port))/binary>>
    },
    Slots = lists:seq(0, 4),
    IDs =
        lists:flatmap(
            fun(Slot) ->
                Body = hb_message:commit(
                    #{ <<"data">> => integer_to_binary(Slot) }, Opts, <<"ans104@1.0">>),
                Assignment = hb_message:commit(
                    #{
                        <<"process">> => ProcID,
                        <<"slot">> => Slot,
                        <<"body">> => Body,
                        <<"type">> => <<"Assignment">>,
                        <<"variant">> => <<"ao.N.1">>
                    },
                    Opts,
                    <<"ans104@1.0">>
                ),
                ok = dev_scheduler_cache:write(ProcID, Assignment, Opts),
                [{hb_message:id(Body, signed, Opts),
                    hb_message:id(Assignment, signed, Opts)}]
            end,
            Slots
        ),
    ok = dev_scheduler_cache:flush(Opts),
    Uploader = start(ProcID, Opts),
    [ Uploader ! {durable, S, none} || S <- Slots ],
    Uploader ! {durable, 4, {Self, msg, assignment}},
    timer:sleep(1500),
    ?assertEqual(-1, cursor(ProcID, Opts)),
    BundlerPID = stub_bundler(Port, [429, 200], Self),
    Posted = receive {posted, 200, Bin} -> Bin after 90000 -> error(no_post) end,
    receive {posted, 429, Retried} -> ?assertEqual(Posted, Retried)
    after 0 -> error(no_refusal) end,
    Archive = ar_bundles:deserialize_item_wrapper(Posted),
    ?assert(ar_bundles:verify_item(Archive)),
    {MessageIDs, AssignmentIDs} = lists:unzip(IDs),
    Tag = fun(Name) -> proplists:get_value(Name, Archive#tx.tags) end,
    ?assertEqual(<<"ao-schedule-archive">>, Tag(<<"Data-Protocol">>)),
    ?assertEqual(<<"2">>, Tag(<<"Archive-Format">>)),
    ?assertEqual(<<"full">>, Tag(<<"Archive-Data">>)),
    ?assertEqual(<<"0">>, Tag(<<"From-Slot">>)),
    ?assertEqual(<<"4">>, Tag(<<"To-Slot">>)),
    ?assertEqual(hb_util:human_id(lists:last(AssignmentIDs)), Tag(<<"Last-Assignment">>)),
    {ok, Inflated} = archive_bundle(Archive#tx.tags, Archive#tx.data),
    ?assert(byte_size(Archive#tx.data) < byte_size(Inflated)),
    Archived = items(Inflated),
    ?assertEqual(MessageIDs ++ AssignmentIDs,
        [ hb_util:human_id(I#tx.id) || I <- Archived ]),
    ?assert(lists:all(fun ar_bundles:verify_item/1, Archived)),
    gateway_reply(<<"100">>),
    PendingEdges = [#{<<"node">> => #{<<"id">> => hb_util:human_id(Archive#tx.id),
        <<"block">> => null}}],
    gateway_reply(hb_json:encode(#{<<"data">> => #{<<"transactions">> =>
        #{<<"edges">> => PendingEdges}}})),
    receive {posted, 200, Reposted} -> ?assertEqual(Posted, Reposted)
    after 10000 -> error(no_pending_repost) end,
    ?assertEqual(-1, cursor(ProcID, Opts)),
    ?assertEqual(4, posted(ProcID, Opts)),
    receive {scheduled, msg, assignment} -> error(premature_confirmation)
    after 0 -> ok end,
    unlink(Uploader),
    exit(Uploader, kill),
    Restarted = start(ProcID, Opts),
    Restarted ! {durable, 4, {Self, msg, assignment}},
    gateway_reply(<<"100">>),
    Edges = [#{<<"node">> => #{<<"id">> => hb_util:human_id(Archive#tx.id),
        <<"block">> => #{<<"height">> => 98}}}],
    gateway_reply(hb_json:encode(#{<<"data">> => #{<<"transactions">> =>
        #{<<"edges">> => Edges}}})),
    receive {scheduled, msg, assignment} -> ok after 10000 -> error(no_answer) end,
    ?assertEqual(4, cursor(ProcID, Opts)),
    unlink(Restarted),
    exit(Restarted, kill),
    unlink(GatewayPID),
    exit(GatewayPID, kill),
    unlink(BundlerPID),
    exit(BundlerPID, kill).

%% @doc Controlled mining evidence without waiting for paid L1 transactions.
stub_gateway(Test) ->
    {ok, Listen} = gen_tcp:listen(0,
        [binary, {active, false}, {reuseaddr, true}, {packet, http_bin}]),
    {ok, Port} = inet:port(Listen),
    Pid = spawn_link(fun() -> gateway_accept(Listen, Test) end),
    {<<"http://localhost:", (integer_to_binary(Port))/binary>>, Pid}.

gateway_accept(Listen, Test) ->
    {ok, Socket} = gen_tcp:accept(Listen),
    gateway_headers(Socket, 0),
    Test ! {gateway_request, self()},
    receive {gateway_response, Body} ->
        gen_tcp:send(Socket, [<<"HTTP/1.1 200 OK\r\ncontent-length: ">>,
            integer_to_binary(byte_size(Body)),
            <<"\r\nconnection: close\r\n\r\n">>, Body])
    after 10000 -> error(no_gateway_response)
    end,
    gen_tcp:close(Socket),
    gateway_accept(Listen, Test).

gateway_headers(Socket, Length) ->
    case gen_tcp:recv(Socket, 0, 5000) of
        {ok, {http_header, _, 'Content-Length', _, Value}} ->
            gateway_headers(Socket, binary_to_integer(Value));
        {ok, http_eoh} ->
            ok = inet:setopts(Socket, [{packet, raw}]),
            case Length of
                0 -> ok;
                _ -> {ok, _} = gen_tcp:recv(Socket, Length, 5000), ok
            end;
        {ok, _} -> gateway_headers(Socket, Length)
    end.

gateway_reply(Body) ->
    receive {gateway_request, Pid} -> Pid ! {gateway_response, Body}
    after 10000 -> error(no_gateway_request)
    end.

%% @doc The items of an ANS-104 bundle, in order.
items(<<Count:256/little, Rest/binary>>) ->
    <<Index:(Count * 64)/binary, Data/binary>> = Rest,
    {Items, <<>>} =
        lists:foldl(
            fun(Size, {Acc, Bin}) ->
                <<Item:Size/binary, Next/binary>> = Bin,
                {[ar_bundles:deserialize_item_wrapper(Item) | Acc], Next}
            end,
            {[], Data},
            [ Size || <<Size:256/little, _:32/binary>> <= Index ]
        ),
    lists:reverse(Items).

%% @doc A bundler that answers each request with the next status in
%% `Statuses' (the last one from then on) and sends what it was posted to
%% `Test'.
stub_bundler(Port, Statuses, Test) ->
    {ok, Listen} = gen_tcp:listen(Port,
        [binary, {active, false}, {reuseaddr, true}, {packet, http_bin}]),
    spawn_link(fun() -> stub_accept(Listen, Statuses, Test) end).
stub_accept(Listen, Statuses, Test) ->
    {ok, Socket} = gen_tcp:accept(Listen),
    ok = gen_tcp:controlling_process(Socket, self()),
    stub_accept(Listen, stub_serve(Socket, Statuses, Test, 0), Test).
stub_serve(Socket, Statuses, Test, Length) ->
    case gen_tcp:recv(Socket, 0, 5000) of
        {ok, {http_header, _, 'Content-Length', _, Value}} ->
            stub_serve(Socket, Statuses, Test, binary_to_integer(Value));
        {ok, {http_header, _, Name, _, Value}} when is_binary(Name) ->
            Test ! {header, string:lowercase(Name), Value},
            stub_serve(Socket, Statuses, Test, Length);
        {ok, http_eoh} ->
            ok = inet:setopts(Socket, [{packet, raw}]),
            {ok, Body} = gen_tcp:recv(Socket, Length, 5000),
            [Status | Rest] = Statuses,
            Test ! {posted, Status, Body},
            gen_tcp:send(Socket, [<<"HTTP/1.1 ">>, integer_to_binary(Status),
                <<" X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n">>]),
            gen_tcp:close(Socket),
            case Rest of [] -> Statuses; _ -> Rest end;
        {ok, _} -> stub_serve(Socket, Statuses, Test, Length);
        {error, _} -> Statuses
    end.

%% @doc A 402, or Turbo's free-tier header on any status, is a bundler that
%% wants paying: the uploader waits the unfunded backoff and says so in
%% `status/0' until a post is taken. A `retry-after' is honoured otherwise.
unfunded_backs_off_test() ->
    Refusal = fun(Status, Headers) ->
        {error, {Status, {url, <<"u">>}, {bytes, 1}, {headers, Headers}, {body, <<>>}}}
    end,
    ?assert(unfunded(Refusal(402, []))),
    ?assert(unfunded(Refusal(403, [{<<"X-Free-Tier-Exhausted">>, <<"true">>}]))),
    ?assertNot(unfunded(Refusal(503, [{<<"retry-after">>, <<"7">>}]))),
    Opts = #{ <<"scheduler-upload-unfunded-backoff-ms">> => 900000 },
    persistent_term:erase(?STATUS),
    ?assertEqual(900000, refused_wait(<<"p">>, Refusal(402, []), 1000, Opts)),
    ?assertMatch(#{ funded := false }, status()),
    ?assertEqual(7000, refused_wait(<<"p">>, Refusal(503, [{<<"Retry-After">>, <<"7">>}]), 1000, Opts)),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    count_posted(full, P, 1 bsl 30, Opts),
    funded(true),
    #{ funded := true, posted := #{ full := #{ bytes := B, usd_per_day := Usd } },
       processes := #{ P := #{ bytes := B, mode := full } } } = status(),
    ?assertEqual(1 bsl 30, B),
    % A GiB taken within the first hour counts as a day's worth 24 times.
    ?assert(Usd > 47.29 * 23).

%% @doc What the uploader reads back is the message that was signed: the same
%% ID, so the item on Arweave is the one the client sent.
read_back_keeps_id_test() ->
    Opts = #{ <<"store">> => [hb_test_utils:test_store()], <<"priv-wallet">> => hb:wallet() },
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Body = hb_message:commit(
        #{ <<"data">> => <<"x">>, <<"action">> => <<"Probe">> }, Opts, <<"ans104@1.0">>),
    Assignment = hb_message:commit(
        #{ <<"process">> => ProcID, <<"slot">> => 0, <<"body">> => Body,
           <<"variant">> => <<"ao.N.1">> },
        Opts, <<"ans104@1.0">>),
    ok = dev_scheduler_cache:write(ProcID, Assignment, Opts),
    {ok, Read} = dev_scheduler_cache:read(ProcID, 0, Opts),
    ?assertEqual(hb_message:id(Body, signed, Opts),
        hb_message:id(hb_maps:get(<<"body">>, Read, #{}, Opts), signed, Opts)),
    ?assertEqual(hb_message:id(Assignment, signed, Opts),
        hb_message:id(Read, signed, Opts)).

%% @doc An ANS-104 message is its own item, ID unchanged. An `httpsig@1.0'
%% message rides in a node-signed item, tagged with its ID, and decodes back to
%% a message whose signature still verifies.
item_test() ->
    Opts = #{ <<"priv-wallet">> => hb:wallet() },
    Ans = hb_message:commit(#{ <<"data">> => <<"a">> }, Opts, <<"ans104@1.0">>),
    AnsItem = item(Ans, Opts),
    ?assert(ar_bundles:verify_item(AnsItem)),
    ?assertEqual(hb_message:id(Ans, signed, Opts),
        hb_util:human_id(AnsItem#tx.id)),
    Sig = hb_message:commit(#{ <<"action">> => <<"Push">>, <<"n">> => 1 },
        Opts#{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>),
    Wrapped = item(Sig, Opts),
    ?assert(ar_bundles:verify_item(Wrapped)),
    ?assertEqual(hb_message:id(Sig, signed, Opts),
        proplists:get_value(<<"Message-Id">>, Wrapped#tx.tags)),
    Back = hb_message:convert(Wrapped#tx.data, <<"structured@1.0">>,
        <<"json@1.0">>, Opts),
    ?assert(hb_message:verify(Back, all, Opts)),
    ?assertEqual(hb_message:id(Sig, signed, Opts),
        hb_message:id(Back, signed, Opts)).

%% @doc An item naming a message by link brings that message along, under its
%% own ID, and whatever it links to; a link this node cannot resolve is
%% passed over.
linked_test() ->
    Opts = #{ <<"store">> => [hb_test_utils:test_store()], <<"priv-wallet">> => hb:wallet() },
    Module = hb_message:commit(
        #{ <<"data">> => <<"return 1">>, <<"content-type">> => <<"text/x-lua">> },
        Opts, <<"ans104@1.0">>),
    {ok, _} = hb_cache:write(Module, Opts),
    ModID = hb_message:id(Module, signed, Opts),
    Missing = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Spawn = sign(<<>>, [{<<"module">>, <<"ao:", ModID/binary>>},
        {<<"other">>, <<"ao:", Missing/binary>>}], Opts),
    ?assertEqual([ModID, Missing], links(Spawn)),
    [Item] = linked([Spawn], Opts),
    ?assertEqual(ModID, hb_util:human_id(Item#tx.id)),
    ?assertEqual([], links(Item)).

%% @doc A message the window already carries in a node-signed wrapper is not
%% brought along a second time for the link its assignment makes to it.
linked_wrapped_test() ->
    Opts = #{ <<"store">> => [hb_test_utils:test_store()], <<"priv-wallet">> => hb:wallet() },
    Proc = hb_message:commit(
        #{ <<"type">> => <<"Process">>, <<"data">> => <<"module source">> },
        Opts#{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>),
    {ok, _} = hb_cache:write(Proc, Opts),
    ProcID = hb_message:id(Proc, signed, Opts),
    Wrapped = item(Proc, Opts),
    Assignment = sign(<<>>, [{<<"body">>, <<"ao:", ProcID/binary>>}], Opts),
    ?assertEqual([], linked([Wrapped, Assignment], Opts)).

%% @doc A refusal names the bundler's reason: its status, why-headers and body.
refusal_is_logged_whole_test_() ->
    {timeout, 30, fun refusal_is_logged_whole/0}.
refusal_is_logged_whole() ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(Listen),
    ok = gen_tcp:close(Listen),
    Base = <<"http://localhost:", (integer_to_binary(Port))/binary>>,
    Stub = stub_bundler(Port, [402], self()),
    Opts = #{ <<"scheduler-upload-url">> => <<Base/binary, "/v1/tx">> },
    {error, {402, {url, URL}, {bytes, 3}, {headers, Headers}, {body, <<>>}}} =
        post(<<"abc">>, Opts),
    ?assertEqual(<<Base/binary, "/v1/tx">>, URL),
    ?assertEqual([], Headers),
    ?assert(logged_header("x-free-tier-exhausted")),
    ?assert(logged_header("Retry-After")),
    ?assertNot(logged_header("date")),
    receive {posted, 402, <<"abc">>} -> ok after 5000 -> error(no_post) end,
    unlink(Stub),
    exit(Stub, kill).

%% @doc The upload list arrives as a list, a numbered message, a JSON array or
%% a comma-separated binary; absent or empty, it lists nothing.
list_option_test() ->
    A = hb_util:human_id(crypto:strong_rand_bytes(32)),
    B = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{},
    ?assertEqual([A, B], list_option([A, B], Opts)),
    ?assertEqual([A, B], list_option(#{ <<"1">> => A, <<"2">> => B }, Opts)),
    ?assertEqual([A, B], list_option(hb_json:encode([A, B]), Opts)),
    ?assertEqual([A, B], list_option(<<A/binary, ", ", B/binary>>, Opts)),
    ?assertEqual([A], list_option(binary_to_list(A), Opts)),
    ?assertEqual([], list_option([], Opts)),
    ?assertEqual([], list_option(<<>>, Opts)),
    ?assertEqual([], list_option(not_found, Opts)),
    ?assert(allowed(A, #{ <<"scheduler-upload-processes">> => <<A/binary, ",", B/binary>> })),
    ?assertNot(allowed(A, #{ <<"scheduler-upload-processes">> => [B] })),
    ?assertNot(allowed(A, #{})).

%% @doc A process off the upload list, or any process on a node with no list,
%% gets no uploader: the bundler is never asked, and no window is written.
unlisted_is_never_uploaded_test_() ->
    {timeout, 30, fun unlisted_is_never_uploaded/0}.
unlisted_is_never_uploaded() ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(Listen),
    ok = gen_tcp:close(Listen),
    Bundler = stub_bundler(Port, [200], self()),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Listed = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Base = #{
        <<"store">> => [hb_test_utils:test_store()],
        <<"priv-wallet">> => hb:wallet(),
        <<"bundler-ans104">> =>
            <<"http://localhost:", (integer_to_binary(Port))/binary>>
    },
    Body = hb_message:commit(#{ <<"data">> => <<"0">> }, Base, <<"ans104@1.0">>),
    Assignment = hb_message:commit(
        #{ <<"process">> => ProcID, <<"slot">> => 0, <<"body">> => Body,
           <<"type">> => <<"Assignment">>, <<"variant">> => <<"ao.N.1">> },
        Base, <<"ans104@1.0">>),
    ok = dev_scheduler_cache:write(ProcID, Assignment, Base),
    ok = dev_scheduler_cache:flush(Base),
    lists:foreach(
        fun(Opts) ->
            ?assertEqual(undefined, start(ProcID, Opts)),
            ?assertNot(allowed(ProcID, Opts))
        end,
        [Base, Base#{ <<"scheduler-upload-processes">> => [Listed] },
            Base#{ <<"scheduler-upload-processes">> => <<>> }]
    ),
    receive {posted, _, _} -> error(unlisted_process_uploaded)
    after 1500 -> ok
    end,
    ?assertEqual(-1, posted(ProcID, Base)),
    ?assertEqual({error, not_found}, hb_store:read(store(Base),
        #{ <<"read">> => window_path(ProcID, 0), <<"exact">> => true }, Base)),
    unlink(Bundler),
    exit(Bundler, kill).

%% Write `Slots' of `ProcID' as ANS-104 bodies and assignments; their
%% `{BodyID, AssignmentID}'s.
write_slots(ProcID, Slots, Opts) ->
    IDs =
        [ begin
            Body = hb_message:commit(
                #{ <<"data">> => integer_to_binary(Slot) }, Opts, <<"ans104@1.0">>),
            Assignment = hb_message:commit(
                #{ <<"process">> => ProcID, <<"slot">> => Slot, <<"body">> => Body,
                   <<"type">> => <<"Assignment">>, <<"variant">> => <<"ao.N.1">> },
                Opts, <<"ans104@1.0">>),
            ok = dev_scheduler_cache:write(ProcID, Assignment, Opts),
            {hb_message:id(Body, signed, Opts), hb_message:id(Assignment, signed, Opts)}
          end
        || Slot <- Slots ],
    ok = dev_scheduler_cache:flush(Opts),
    IDs.

test_opts() ->
    #{ <<"store">> => [hb_test_utils:test_store()], <<"priv-wallet">> => hb:wallet() }.

%% @doc A window built from the bytes the node kept is the window built from
%% the store, byte for byte, and the bytes go once it is built. The bodies
%% arrive as a client sends them: items signed outside the node, decoded as
%% the HTTP server decodes them, their bytes kept as it keeps them; the
%% assignments are signed as the scheduler signs them, and named by the keys
%% the server sends with each slot.
kept_bytes_window_test() ->
    Opts = test_opts(),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Client = ar_wallet:new(),
    Slots =
        lists:append([ begin
            Data = <<"slot ", (integer_to_binary(Slot))/binary>>,
            TX = ar_bundles:sign_item(
                #tx{ format = ans104, data = Data, data_size = byte_size(Data),
                    tags = [{<<"Action">>, <<"Probe">>},
                        {<<"N">>, integer_to_binary(Slot)}] },
                Client),
            Bytes = ar_bundles:serialize(TX),
            ok = hb_item_bytes:put_verified(Bytes,
                <<"/", ProcID/binary, "~process@1.0/schedule">>,
                Opts#{ <<"scheduler-upload-processes">> => [ProcID] }),
            Body = hb_message:with_only_committed_deep(
                hb_http:decode(<<"ans104@1.0">>, Bytes, Opts), Opts),
            Assignment = hb_message:commit(
                #{ <<"process">> => ProcID, <<"slot">> => Slot, <<"body">> => Body,
                   <<"type">> => <<"Assignment">>, <<"variant">> => <<"ao.N.1">> },
                Opts#{ keep_item_bytes => true }, <<"ans104@1.0">>),
            ok = dev_scheduler_cache:write(ProcID, Assignment, Opts),
            ?assertEqual(Bytes, ar_bundles:serialize(kept_item(Body, Opts))),
            ?assertEqual(Bytes, ar_bundles:serialize(item(Body, Opts))),
            ?assertEqual(ar_bundles:serialize(item(Assignment, Opts)),
                ar_bundles:serialize(kept_item(Assignment, Opts))),
            {ok, BodyKey} = hb_item_bytes:key(Body, Opts),
            {ok, AssignmentKey} = hb_item_bytes:key(Assignment, Opts),
            [{Slot, {BodyKey, AssignmentKey}, [Body, Assignment]}]
          end
        || Slot <- lists:seq(0, 4) ]),
    ok = dev_scheduler_cache:flush(Opts),
    Keys = maps:from_list([ {Slot, K} || {Slot, K, _} <- Slots ]),
    Messages = lists:append([ M || {_, _, M} <- Slots ]),
    Kept = fun() -> lists:usort([ hb_item_bytes:lookup(M, Opts) =/= not_found || M <- Messages ]) end,
    ?assertEqual([true], Kept()),
    % The server's keys name every slot: none is read from the store, which
    % holds no slot of `Elsewhere' at all.
    Elsewhere = hb_util:human_id(crypto:strong_rand_bytes(32)),
    {2, 4, FromKept} =
        prepare_window(Elsewhere, 0, 4, full, ?DEFAULT_WINDOW_BYTES, Keys, Opts),
    ?assertEqual([false], Kept()),
    {2, 4, FromStore} = prepare_window(ProcID, 0, 4, full, ?DEFAULT_WINDOW_BYTES, Opts),
    A = ar_bundles:deserialize_item_wrapper(FromKept),
    B = ar_bundles:deserialize_item_wrapper(FromStore),
    ?assertEqual(archive_bundle(B#tx.tags, B#tx.data), archive_bundle(A#tx.tags, A#tx.data)),
    ?assertEqual(B#tx.data, A#tx.data),
    Tag = fun(Name, I) -> proplists:get_value(Name, I#tx.tags) end,
    ?assertEqual(Tag(<<"Last-Assignment">>, B), Tag(<<"Last-Assignment">>, A)).

%% @doc A full window's data is the same bytes every time it is prepared (the
%% signature, and so the item's ID, is salted), and smaller than what it
%% carries; a fingerprint window carries only the last assignment's ID.
window_shapes_test() ->
    Opts = test_opts(),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    IDs = write_slots(ProcID, lists:seq(0, 9), Opts),
    {_, LastID} = lists:last(IDs),
    {2, 9, A} = prepare_window(ProcID, 0, 9, full, ?DEFAULT_WINDOW_BYTES, Opts),
    {2, 9, B} = prepare_window(ProcID, 0, 9, full, ?DEFAULT_WINDOW_BYTES, Opts),
    ItemA = ar_bundles:deserialize_item_wrapper(A),
    ItemB = ar_bundles:deserialize_item_wrapper(B),
    ?assert(ar_bundles:verify_item(ItemA)),
    ?assertEqual(ItemA#tx.data, ItemB#tx.data),
    ?assertNotEqual(ItemA#tx.id, ItemB#tx.id),
    {ok, Inflated} = archive_bundle(ItemA#tx.tags, ItemA#tx.data),
    ?assert(byte_size(ItemA#tx.data) < byte_size(Inflated)),
    ?assertEqual(hb_util:human_id(LastID),
        proplists:get_value(<<"Last-Assignment">>, ItemA#tx.tags)),
    {2, 9, F} = prepare_window(ProcID, 3, 9, fingerprint, ?DEFAULT_WINDOW_BYTES, Opts),
    Fp = ar_bundles:deserialize_item_wrapper(F),
    ?assert(ar_bundles:verify_item(Fp)),
    ?assertEqual(hb_util:native_id(LastID), Fp#tx.data),
    ?assertEqual(<<"fingerprint">>, proplists:get_value(<<"Archive-Data">>, Fp#tx.tags)),
    ?assertEqual(<<"3">>, proplists:get_value(<<"From-Slot">>, Fp#tx.tags)),
    ?assertEqual(<<"9">>, proplists:get_value(<<"To-Slot">>, Fp#tx.tags)),
    ?assertEqual({error, fingerprint_only}, archive_bundle(Fp#tx.tags, Fp#tx.data)),
    ?assert(byte_size(F) < 1300).

%% @doc A window is cut before the slot that takes it past the byte cap, and
%% always carries at least one slot.
byte_cap_cuts_window_test() ->
    Opts = test_opts(),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    IDs = write_slots(ProcID, lists:seq(0, 5), Opts),
    {2, 0, One} = prepare_window(ProcID, 0, 5, full, 1, Opts),
    Item = ar_bundles:deserialize_item_wrapper(One),
    {ok, Inflated} = archive_bundle(Item#tx.tags, Item#tx.data),
    [{Body0, Assignment0} | _] = IDs,
    ?assertEqual([Body0, Assignment0],
        [ hb_util:human_id(I#tx.id) || I <- items(Inflated) ]),
    {2, Two, _} = prepare_window(ProcID, 0, 5, full, 2 * byte_size(Inflated), Opts),
    ?assert(Two >= 1 andalso Two < 5).

%% @doc A window persisted by the format 1 build (an outer bundle, before
%% compression) still posts byte for byte and confirms on its own items.
legacy_window_record_test() ->
    Opts = test_opts(),
    Plain = sign(<<"m">>, [], Opts),
    Archive = sign(bundle_data([sign(<<"a">>, [], Opts)]),
        [{<<"Data-Protocol">>, <<"ao-schedule-archive">>}], Opts),
    Outer = ar_bundles:serialize(sign(bundle_data([Plain, Archive]),
        [{<<"Bundle-Format">>, <<"binary">>}, {<<"Bundle-Version">>, <<"2.0.0">>}], Opts)),
    ?assertEqual({7, Outer}, saved_window(binary_to_term(term_to_binary({7, Outer})))),
    ?assertEqual(lists:usort([hb_util:human_id(Plain#tx.id), hb_util:human_id(Archive#tx.id)]),
        posted_ids({7, Outer})),
    New = ar_bundles:serialize(Archive),
    ?assertEqual({3, New}, saved_window({2, 3, New})),
    ?assertEqual([hb_util:human_id(Archive#tx.id)], posted_ids({2, 3, New})),
    ?assertEqual({ok, <<"raw">>}, archive_bundle([], <<"raw">>)).

%% @doc A push another node must verify asks for the window early: once
%% `flush_at' passes the window is due, long before the fingerprint latency,
%% and the uploader wakes for it; with nothing pending it is forgotten.
flush_within_test() ->
    S = #{ cursor => 10, target => 12, confirmed => 10, pending_since => undefined,
        window_slots => 100, latency => 3600000 },
    Waiting = pending(S, 0),
    ?assertNot(due(Waiting, 10000)),
    Asked = Waiting#{ flush_at => 5000 },
    ?assertNot(due(Asked, 4999)),
    ?assert(due(Asked, 5000)),
    ?assertEqual(3000, wake_after(Asked, 2000)),
    ?assertEqual(undefined, maps:get(flush_at, pending(Asked#{ cursor => 12 }, 6000))).

%% @doc A window goes up when `window-slots' slots wait or the oldest has
%% waited `latency'; the uploader sleeps until whichever comes first.
batching_test() ->
    S = #{ cursor => 10, target => 10, confirmed => 10, pending_since => undefined,
        window_slots => 100, latency => 5000 },
    ?assertNot(due(pending(S, 0), 0)),
    ?assertEqual(infinity, wake_after(pending(S, 0), 0)),
    Waiting = pending(S#{ target => 15 }, 10),
    ?assertEqual(10, maps:get(pending_since, Waiting)),
    ?assertNot(due(Waiting, 5009)),
    ?assert(due(Waiting, 5010)),
    ?assertEqual(3000, wake_after(Waiting, 2010)),
    ?assertEqual(1000, wake_after(Waiting#{ confirmed => 5 }, 2010)),
    % A later slot does not restart the wait; a full window goes at once.
    ?assertEqual(10, maps:get(pending_since, pending(Waiting#{ target => 16 }, 900))),
    ?assert(due(Waiting#{ target => 110 }, 10)),
    ?assertEqual(undefined, maps:get(pending_since, pending(Waiting#{ cursor => 15 }, 900))).

%% @doc The full list wins; the fingerprint list archives only fingerprints.
%% A process that joined is fingerprinted, after a restart too (the row is in
%% the store), and a listed one keeps its mode.
mode_test() ->
    A = hb_util:human_id(crypto:strong_rand_bytes(32)),
    B = hb_util:human_id(crypto:strong_rand_bytes(32)),
    C = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{ <<"store">> => [hb_test_utils:test_store()],
        <<"scheduler-upload-processes">> => [A],
        <<"scheduler-fingerprint-processes">> => [A, B] },
    ?assertEqual(full, mode(A, Opts)),
    ?assertEqual(fingerprint, mode(B, Opts)),
    ?assertNot(allowed(B, Opts)),
    ?assertEqual(none, mode(C, Opts)),
    ok = mark(C, Opts),
    ok = mark(A, Opts),
    ok = hb_store:flush(store(Opts), Opts),
    ?assertEqual(fingerprint, mode(C, Opts)),
    ?assertNot(allowed(C, Opts)),
    ?assertEqual(full, mode(A, Opts)),
    % A process already in the set gets no row: off the lists, A is unmarked.
    ?assertEqual(none, mode(A, maps:without([<<"scheduler-upload-processes">>,
        <<"scheduler-fingerprint-processes">>], Opts))),
    ?assertEqual(none, mode(hb_util:human_id(crypto:strong_rand_bytes(32)), Opts)).

%% @doc A process marked durably whose wake was lost (the node stopped
%% between the two: no server, no uploader) is woken by the boot sweep, and
%% its uploader posts its windows from its cursor. Sweeping again starts no
%% second uploader.
boot_sweep_wakes_joined_test_() ->
    {timeout, 60, fun boot_sweep_wakes_joined/0}.
boot_sweep_wakes_joined() ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(Listen),
    ok = gen_tcp:close(Listen),
    Bundler = stub_bundler(Port, [200], self()),
    Store = (hb_test_utils:test_store(hb_store_lmdb, <<"fingerprint-boot">>))#{
        <<"capacity">> => 1 bsl 30 },
    Opts = #{ <<"priv-wallet">> => hb:wallet(), <<"store">> => [Store],
        <<"scheduling-mode">> => local_confirmation,
        <<"process-compute-on-schedule">> => false,
        <<"scheduler-upload-spawns">> => false,
        <<"scheduler-fingerprint-latency-ms">> => 0,
        <<"scheduler-upload-gateway">> => <<"http://127.0.0.1:1">>,
        <<"bundler-ans104">> => <<"http://localhost:", (integer_to_binary(Port))/binary>> },
    ok = hb_store:start([Store], #{}, Opts),
    Proc = hb_message:commit(#{
        <<"device">> => <<"process@1.0">>, <<"type">> => <<"Process">>,
        <<"scheduler-device">> => <<"scheduler@1.0">>,
        <<"scheduler-location">> => hb_util:human_id(ar_wallet:to_address(hb:wallet())),
        <<"test-random-seed">> => rand:uniform(1 bsl 40) }, Opts),
    D = hb_util:human_id(hb_message:id(Proc, all, Opts)),
    Server = dev_scheduler_server:start(D, Proc, Opts),
    [ dev_scheduler_server:schedule(Server,
        hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => N }, Opts))
    || N <- [1, 2, 3] ],
    % The crash: the mark is durable, the wake never ran.
    dev_scheduler_server:stop(Server),
    Stopped = fun() -> dev_scheduler_registry:find(D, false, Opts) =:= not_found end,
    Wait = fun Wait(F, 0) -> ?assert(F());
               Wait(F, N) -> case F() of true -> ok; false -> timer:sleep(50), Wait(F, N - 1) end
           end,
    Wait(Stopped, 100),
    ok = mark(D, Opts),
    ok = hb_store:flush(store(Opts), Opts),
    receive {posted, _, _} -> error(posted_before_the_sweep) after 300 -> ok end,
    Sweep = fun() ->
        hb_ao:raw(<<"scheduler@1.0">>, #{}, #{ <<"path">> => <<"fingerprints">> },
            Opts#{ <<"scheduler-fingerprint-sweep">> => true })
    end,
    {ok, #{ <<"started">> := 1 }} = Sweep(),
    Item =
        receive {posted, 200, Body} -> ar_bundles:deserialize_item_wrapper(Body)
        after 15000 -> error(no_window_posted)
        end,
    Tag = fun(Name) -> proplists:get_value(Name, Item#tx.tags) end,
    ?assertEqual(D, Tag(<<"Process">>)),
    ?assertEqual(<<"0">>, Tag(<<"From-Slot">>)),
    ?assertEqual(<<"2">>, Tag(<<"To-Slot">>)),
    ?assertEqual(<<"fingerprint">>, Tag(<<"Archive-Data">>)),
    Wait(fun() -> posted(D, Opts) =:= 2 end, 100),
    Running = dev_scheduler_registry:find(D, false, Opts),
    #{ uploader := Uploader } = dev_scheduler_server:info(Running),
    ?assert(is_pid(Uploader)),
    {ok, _} = Sweep(),
    timer:sleep(200),
    ?assertMatch(#{ uploader := Uploader }, dev_scheduler_server:info(Running)),
    dev_scheduler_server:stop(Running),
    unlink(Bundler),
    exit(Bundler, kill).

%% @doc A sender a scan joins has its first window posted within the push
%% flush window, not at the fingerprint latency: its server is woken and told
%% to flush, as the process a push waits on is.
scan_joined_sender_flushes_soon_test() ->
    Opts = #{ <<"priv-wallet">> => hb:wallet(), <<"store">> => [hb_test_utils:test_store()],
        <<"scheduler-fingerprint-push-flush-ms">> => 250 },
    D = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Test = self(),
    Server = spawn(fun Loop() -> receive M -> Test ! {server, M}, Loop() end end),
    Name = {<<"scheduler@1.0">>, hb_opts:address(hb:wallet(), Opts), D},
    hb_name:register(Name, Server),
    try
        ok = join_senders([D], Opts, hb:wallet()),
        ?assertEqual(fingerprint, mode(D, Opts)),
        ?assertEqual(fingerprint, receive {server, M1} -> M1 after 2000 -> none end),
        ?assertEqual({fingerprint_flush, 250}, receive {server, M2} -> M2 after 2000 -> none end)
    after
        hb_name:unregister(Name),
        exit(Server, kill)
    end.

%% @doc Only a sender admitted under `local' policy is a process this node
%% schedules: a trusted or verified peer's sender, or a message admitted from
%% nobody, names none.
origin_test() ->
    D = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Admitted = fun(Policy) -> #{ <<"admit-policy">> => Policy, <<"admit-process">> => D } end,
    ?assertEqual(D, origin(Admitted(<<"local">>), #{})),
    ?assertEqual(none, origin(Admitted(<<"trusted">>), #{})),
    ?assertEqual(none, origin(Admitted(<<"verified">>), #{})),
    ?assertEqual(none, origin(#{ <<"from-process">> => D }, #{})).

%% @doc An item signed by a scheduling key of its own (`scheduler-key-type')
%% is paid for by the addresses `scheduler-upload-paid-by' names, one
%% `x-paid-by' header each; the signer itself is never named, and with no
%% payer set no header goes (the signer pays, as before).
paid_by_header_test_() ->
    {timeout, 30, fun paid_by_header/0}.
paid_by_header() ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(Listen),
    ok = gen_tcp:close(Listen),
    Base = <<"http://localhost:", (integer_to_binary(Port))/binary>>,
    Stub = stub_bundler(Port, [200, 200], self()),
    Sched = ar_wallet:new(?EDDSA_KEY_TYPE),
    SchedAddr = hb_util:human_id(ar_wallet:to_address(Sched)),
    Payer = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{ <<"scheduler-upload-url">> => <<Base/binary, "/v1/tx">>,
        <<"priv-wallet">> => Sched,
        <<"scheduler-upload-paid-by">> => <<Payer/binary, ",", SchedAddr/binary>> },
    ?assertEqual([Payer], paid_by(Opts)),
    {ok, 0} = post(<<"abc">>, Opts),
    receive {posted, 200, <<"abc">>} -> ok after 5000 -> error(no_post) end,
    ?assertEqual([Payer], paid_by_headers()),
    Unpaid = maps:remove(<<"scheduler-upload-paid-by">>, Opts),
    ?assertEqual([], paid_by(Unpaid)),
    {ok, 0} = post(<<"def">>, Unpaid),
    receive {posted, 200, <<"def">>} -> ok after 5000 -> error(no_post) end,
    ?assertEqual([], paid_by_headers()),
    unlink(Stub),
    exit(Stub, kill).

paid_by_headers() ->
    receive {header, <<"x-paid-by">>, V} -> [V | paid_by_headers()]
    after 0 -> flush_headers(), []
    end.
flush_headers() ->
    receive {header, _, _} -> flush_headers() after 0 -> ok end.

%% @doc `~bundler@1.0' names this node's own bundler; any URL is posted to
%% whole; with neither, the `bundler-ans104' node's `/tx'.
%% @doc The bundler is handed the wallet as `priv-wallet' only.
bundler_opts_test() ->
    W = ar_wallet:new(),
    BOpts = bundler_opts(#{ <<"bundler-wallet">> => W, <<"priv-wallet">> => other }),
    ?assertEqual(W, maps:get(<<"priv-wallet">>, BOpts)),
    ?assertNot(maps:is_key(<<"bundler-wallet">>, BOpts)).

upload_targets_test() ->
    ?assertEqual([self], upload_targets(#{ <<"scheduler-upload-url">> => <<"~bundler@1.0">> })),
    ?assertEqual(["https://upload.ardrive.io/v1/tx"], upload_targets(
        #{ <<"scheduler-upload-url">> => <<"https://upload.ardrive.io/v1/tx">> })),
    ?assertEqual([self, "https://upload.ardrive.io/v1/tx"], upload_targets(
        #{ <<"scheduler-upload-url">> =>
            [<<"~bundler@1.0">>, <<"https://upload.ardrive.io/v1/tx">>] })),
    ?assertEqual(["https://u/v1/tx", "https://p/~bundler@1.0/item"], upload_targets(
        #{ <<"scheduler-upload-url">> => <<"https://u/v1/tx,https://p/~bundler@1.0/item">> })),
    ?assertEqual(["http://b:1/tx"], upload_targets(#{ <<"bundler-ans104">> => <<"http://b:1">> })),
    ?assertEqual("application/ans104", content_type("https://p/~bundler@1.0/item")),
    ?assertEqual("application/octet-stream", content_type("https://upload.ardrive.io/v1/tx")).

%% @doc Own bundling: a window the bundler holds is queued once however often
%% it is posted, and its re-post clock waits while it is queued; once its
%% bundle is handed to Arweave the clock runs from then; posted elsewhere, it
%% runs from the post.
own_bundler_pending_test_() ->
    {timeout, 60, fun own_bundler_pending/0}.
own_bundler_pending() ->
    {Mock, GatewayOpts} = hb_mock_server:start_arweave_gateway(#{
        price => {200, <<"12345">>},
        tx_anchor => {200, hb_util:encode(crypto:strong_rand_bytes(32))}
    }),
    try
        Opts = (maps:remove(<<"bundler-accept">>, GatewayOpts))#{
            <<"store">> => [hb_test_utils:test_store()],
            <<"priv-wallet">> => ar_wallet:new(?EDDSA_KEY_TYPE),
            <<"scheduler-upload-url">> => <<"~bundler@1.0">>,
            <<"bundler-wallet">> => ar_wallet:new(),
            <<"bundler-max-items">> => 2,
            <<"bundler-max-bundle-dispatch-delay">> => 600000,
            <<"bundler-max-idle-time">> => 600000
        },
        Item = fun(Data) -> ar_bundles:serialize(
            sign(Data, [{<<"Data-Protocol">>, <<"ao-schedule-archive">>}], Opts)) end,
        First = Item(<<"first">>),
        fund(Opts),
        ?assertEqual(100, pending_since(First, 100, self, Opts)),
        {ok, 0} = post(First, Opts),
        ?assertEqual(held, pending_since(First, 100, self, Opts)),
        % Held: taken as posted, and not queued a second time.
        {ok, 0} = post(First, Opts),
        BOpts = bundler_opts(Opts),
        Bundler = bundler(BOpts),
        ?assertEqual(1, length(element(5, Bundler:get_state(BOpts)))),
        ?assertEqual([], hb_mock_server:get_requests(tx, 1, Mock, 500)),
        % A second item fills the two-item bundle: it goes up and is seeded.
        Handed = erlang:system_time(second),
        {ok, 0} = post(Item(<<"second">>), Opts),
        [_] = hb_mock_server:get_requests(tx, 1, Mock),
        hb_util:wait_until(fun() -> pending_since(First, 100, self, Opts) =/= held end, 10000),
        ?assert(pending_since(First, 100, self, Opts) >= Handed),
        ?assertEqual(100, pending_since(First, 100, "https://upload.ardrive.io/v1/tx", Opts))
    after
        hb_mock_server:stop(Mock)
    end.

%% @doc A target that refuses (here 402, unfunded) hands the window to the
%% next at once; a re-post starts after the target that last took it, and
%% wraps. Status counts each target's posts and fallbacks.
fallback_test_() ->
    {timeout, 30, fun fallback/0}.
fallback() ->
    Port = fun() ->
        {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
        {ok, P} = inet:port(L),
        ok = gen_tcp:close(L),
        P
    end,
    [P1, P2] = [Port(), Port()],
    URL = fun(P) -> <<"http://localhost:", (integer_to_binary(P))/binary, "/v1/tx">> end,
    Refuses = stub_bundler(P1, [402], self()),
    Takes = stub_bundler(P2, [200], self()),
    Opts = #{ <<"scheduler-upload-url">> => [URL(P1), URL(P2)] },
    persistent_term:erase(?STATUS),
    ?assertEqual({ok, 1}, post(<<"abc">>, Opts)),
    receive {posted, 402, <<"abc">>} -> ok after 5000 -> error(no_first_post) end,
    receive {posted, 200, <<"abc">>} -> ok after 5000 -> error(no_fallback_post) end,
    Second = URL(P2),
    #{ targets := #{ Second := #{ posts := 1, fallbacks := 1, bytes := 3 } } } = status(),
    % From the second: it takes it; the first is not asked.
    ?assertEqual({ok, 1}, post(<<"def">>, 1, Opts)),
    receive {posted, 200, <<"def">>} -> ok after 5000 -> error(no_post) end,
    receive {posted, _, <<"def">>} -> error(asked_twice) after 300 -> ok end,
    % None takes it: the first target's refusal.
    ?assertMatch({error, {402, _, _, _, _}},
        post(<<"ghi">>, Opts#{ <<"scheduler-upload-url">> => [URL(P1)] })),
    [ begin unlink(S), exit(S, kill) end || S <- [Refuses, Takes] ].

%% @doc The shared bundler, from a sender's side (public's order: Turbo
%% first): Turbo refuses, so the window goes to another node's
%% `~bundler@1.0/item' as `application/ans104', is queued there once however
%% often it is sent, and is paid for from the sender's balance. A window its
%% balance cannot pay for is refused 402, and Turbo, back, takes it.
%% `/~bundler@1.0/spend' shows the balance and the bytes.
shared_bundler_test_() ->
    {timeout, 90, fun shared_bundler/0}.
shared_bundler() ->
    {Mock, GatewayOpts} = hb_mock_server:start_arweave_gateway(#{
        price => {200, <<"12345">>},
        tx_anchor => {200, hb_util:encode(crypto:strong_rand_bytes(32))}
    }),
    Sched = ar_wallet:new(?EDDSA_KEY_TYPE),
    Signer = hb_util:human_id(ar_wallet:to_address(Sched)),
    Opts = #{ <<"priv-wallet">> => Sched },
    Item = fun(Data) -> ar_bundles:serialize(
        sign(Data, [{<<"Data-Protocol">>, <<"ao-schedule-archive">>}], Opts)) end,
    First = Item(<<"first">>),
    {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    {ok, TurboPort} = inet:port(L),
    ok = gen_tcp:close(L),
    Turbo = <<"http://localhost:", (integer_to_binary(TurboPort))/binary, "/v1/tx">>,
    Stub = stub_bundler(TurboPort, [402, 402, 200], self()),
    try
        Store = hb_test_utils:test_store(hb_store_lmdb),
        Node = hb_http_server:start_node((maps:remove(<<"bundler-accept">>, GatewayOpts))#{
            <<"priv-wallet">> => ar_wallet:new(),
            <<"store">> => Store,
            <<"bundler-accept">> => [Signer],
            <<"bundler-max-bundle-dispatch-delay">> => 600000,
            <<"bundler-max-idle-time">> => 600000
        }),
        {ok, Bundler} = hb_device_load:reference(<<"bundler@1.0">>, #{}),
        % Enough for the first window, not for a second of the same size.
        Price = Bundler:price(byte_size(First), 12345),
        Funded = Price + Price div 2,
        ok = Bundler:credit(<<"transfer-1">>, Signer, Funded, #{ <<"store">> => Store }),
        Shared = <<(string:trim(Node, trailing, "/"))/binary, "/~bundler@1.0/item">>,
        Sender = Opts#{ <<"scheduler-upload-url">> => [Turbo, Shared] },
        ?assertEqual({ok, 1}, post(First, Sender)),
        ?assertEqual({ok, 1}, post(First, Sender)),
        Spend = fun() ->
            {ok, S} = hb_http:get(Node, <<"/~bundler@1.0/spend">>, #{}),
            List = hb_json:decode(hb_maps:get(<<"signers">>, S, <<"[]">>, #{})),
            case [ R || R <- List, hb_maps:get(<<"signer">>, R, none, #{}) =:= Signer ] of
                [Row] -> Row;
                [] -> #{}
            end
        end,
        % Charged once: the second post found it queued.
        Left = hb_util:int(hb_maps:get(<<"balance">>, Spend(), -1, #{})),
        ?assert(Left >= 0),
        ?assert(Left < Price),
        ?assert(Left >= Funded - Price - 64),
        ?assert(hb_util:int(hb_maps:get(<<"bytes">>, Spend(), 0, #{})) >= byte_size(First)),
        % Unpaid: 402 from the bundler, and Turbo takes it.
        ?assertEqual({ok, 0}, post(Item(<<"second">>), 1, Sender)),
        ?assertEqual(Left, hb_util:int(hb_maps:get(<<"balance">>, Spend(), -1, #{}))),
        % Nothing was bundled yet: the queue waits for its dispatch delay.
        ?assertEqual([], hb_mock_server:get_requests(tx, 1, Mock, 300))
    after
        unlink(Stub),
        exit(Stub, kill),
        hb_mock_server:stop(Mock)
    end.


%% Credit the scheduler key that signs windows on this node's own bundler.
fund(Opts) ->
    BOpts = bundler_opts(Opts),
    Signer = hb_util:human_id(ar_wallet:to_address(maps:get(<<"priv-wallet">>, Opts))),
    ok = (bundler(BOpts)):credit(<<"transfer">>, Signer, 1_000_000_000, BOpts).

%% @doc A process archived through the node's own bundler: its window, signed
%% by the scheduler key, goes up in an L1 bundle signed and paid for by the
%% node's wallet, and the window's item is in it.
own_bundler_uploads_test_() ->
    {timeout, 60, fun own_bundler_uploads/0}.
own_bundler_uploads() ->
    {Mock, GatewayOpts} = hb_mock_server:start_arweave_gateway(#{
        price => {200, <<"12345">>},
        tx_anchor => {200, hb_util:encode(crypto:strong_rand_bytes(32))}
    }),
    try
        Node = ar_wallet:new(),
        NodeOpts = (maps:remove(<<"bundler-accept">>, GatewayOpts))#{
            <<"store">> => [hb_test_utils:test_store()],
            <<"priv-wallet">> => Node,
            <<"bundler-max-items">> => 1,
            <<"scheduler-upload-url">> => <<"~bundler@1.0">>,
            <<"scheduler-upload-gateway">> => <<"http://127.0.0.1:1">>,
            <<"scheduler-upload-latency-ms">> => 0,
            <<"scheduler-upload-spawns">> => false
        },
        ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
        Opts = NodeOpts#{
            <<"priv-wallet">> => ar_wallet:new(?EDDSA_KEY_TYPE),
            <<"scheduler-upload-processes">> => [ProcID]
        },
        _ = write_slots(ProcID, lists:seq(0, 2), Opts),
        fund(Opts#{ <<"bundler-wallet">> => Node }),
        Uploader = start(ProcID, -1, Opts, NodeOpts),
        Uploader ! {durable, 2, none},
        [Posted] = hb_mock_server:get_requests(tx, 1, Mock, 20000),
        TX = hb_json:decode(maps:get(<<"body">>, Posted)),
        ?assertEqual(hb_util:encode(ar_wallet:to_pubkey(Node)), maps:get(<<"owner">>, TX)),
        hb_util:wait_until(fun() -> posted(ProcID, Opts) =:= 2 end, 10000),
        {ok, Saved} = hb_store:read(store(Opts),
            #{ <<"read">> => window_path(ProcID, 0), <<"exact">> => true }, Opts),
        [WindowID] = posted_ids(binary_to_term(Saved, [safe])),
        BOpts = bundler_opts(Opts#{ <<"bundler-wallet">> => Node }),
        Bundler = bundler(BOpts),
        hb_util:wait_until(
            fun() -> Bundler:item_state(WindowID, BOpts) =/= queued end, 10000),
        ?assertNotEqual(not_found, Bundler:item_state(WindowID, BOpts)),
        unlink(Uploader),
        exit(Uploader, kill)
    after
        hb_mock_server:stop(Mock)
    end.
