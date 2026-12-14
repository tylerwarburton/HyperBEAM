%%% @doc This attestor's own computation of PUSD. The attestor acts only on
%%% the state this module computes, and this module uses only what it
%%% verified: of every message it is given (the process, each assignment, each
%%% assignment's message) it keeps just what real signatures vouch for, and
%%% nothing else is read, stored or computed on.
%%%
%%% `view/3' brings the replica forward and returns PUSD's state after the
%%% last verified slot. The scheduler's URL is transport only.
%%%
%%%   - The process: what a real signature vouches for, and only if that is
%%%     the message whose ID is PUSD's.
%%%   - An assignment: what PUSD's scheduler's signature vouches for, if it is
%%%     the next slot of PUSD and its `base-hashpath' continues the chain. One
%%%     that carries no signature at all counts once a later slot the
%%%     scheduler signed continues the chain through it (`advance/2').
%%%   - Its message: what a real signature on it vouches for, if it names no
%%%     other process as its `target'. A message with no signature at all is
%%%     an unsigned input, exactly as PUSD receives it: the assignment, not
%%%     the message, is what put it in the schedule.
%%%
%%% A real signature is a commitment with a committer (`hb_message:signers/2':
%%% any signature type HB verifies) that verifies; an hmac names nobody and
%%% vouches for nothing. Which of those PUSD believes is PUSD's own rule.
%%%
%%% Only the assignment's provenance, or a signature that fails to verify,
%%% stops the replica: the first such slot is where the replica stays; the attestor
%%% acts on the verified state before it. Accepted slots go to a store of the
%%% replica's own, and PUSD is computed there with options that read nothing
%%% computed elsewhere on the node (no workers, no shared hot cache, no
%%% look-ahead, no joining another request's computation) and with the
%%% result-affecting options pinned to what our nodes run.
%%%
%%% Caught up means at the schedule's head, and nothing else. The head is
%%% what the schedule's source says it holds: for an Arweave-scheduled process
%%% the slots THIS node's `~arweave-scheduler@1.0' materialized (it already
%%% follows PUSD, from blocks it verified; the replica reads that schedule and
%%% builds no second one), for `scheduler@1.0' what the scheduler served. Until
%%% the replica's slot is the head, `stopped' says how far behind it is, and
%%% an attestor endorses nothing (`dev_bridge_attestor:endorse/2'). An empty
%%% read is not the head: the replica of the root sat at slot 7 for twenty
%%% minutes with `stopped: null' while its node held 207 slots (2026-11-16).
%%%
%%% Two stores, kept beside a cursor (slot, chain, last assignment, compute
%%% key): `<pusd>' holds what was verified (the process, its module, each
%%% accepted assignment), which no code change touches, and which the cold
%%% tier ships and trims to its hot window like the node's own schedule;
%%% `<pusd>.computed' holds the newest computed states, the work of the code
%%% that computed them: the head and the newest snapshots, pruned every
%%% `?PRUNE_SLOTS' slots (`prune/1'), since the attestor acts on the head
%%% alone and any other slot is recomputed from what was verified.
%%%
%%% The compute key (`compute_key/1') names that code: the object code of
%%% every module PUSD's computation runs (`?COMPUTE_MODULES'). A cursor
%%% written under another key drops only the computed store, and the replica
%%% recomputes from the assignments it keeps, a slice at a time, so a change
%%% to the code that computes PUSD is never hidden behind a result the old
%%% code cached, and never fetches or verifies the schedule again. An upgrade
%%% that changes no such module keeps the computed store: keyed on the build,
%%% rc7 -> rc8 (the attestor and gas, none of it PUSD's computation) had every
%%% attestor recompute 7,017 slots and endorse nothing for 1.5 h (2026-12-07).
%%% A cursor that cannot be read, or from before the two stores, drops both
%%% and starts over from slot 0.
-module(lib_bridge_replica).
-export([view/3]).
%% For `dev_scheduler_follower', which follows any process this way.
-export([load/4, load/5, forward/1, forward/2, slot_path/3, prune/1]).
%% For `dev_bridge_attestor', which reads a ledger's spawn before it endorses
%% that ledger's registration.
-export([spawned/3, schedulers/2]).
-export([compute_key/1, compute_modules/1]).
%% For `lib_process_asof': what a replica reads of another process.
-export([as_of_source/3]).
-ifdef(TEST).
-export([compute/2, compute_path/2, off_compute_modules/1, execution_opts/3]).
-endif.
%% Node-local policy that must never change what a replica computes: a
%% replica computes the process as its own scheduler does, whatever this node
%% decided for its own users. `wasm-patch-fuel-*' is this node's fuel floor
%% (`dev_wasm_patch:fuel/5'): a slot that traps under the sender's budget
%% completed in a replica under Paralith's 2e12 floor, so its outbox differed
%% and the follower refused the sender's real entries. `process-compute-deny'
%% retires a process for this node's users, never for verification. Both
%% spellings, as a node message may carry either.
-define(NODE_POLICY_OPTS, [
    <<"wasm-patch-fuel-per-slot">>, wasm_patch_fuel_per_slot,
    <<"wasm-patch-fuel-init">>, wasm_patch_fuel_init,
    <<"process-compute-deny">>, process_compute_deny
]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%% Assignments verified per call of `forward/1', at most: a replica far
%% behind catches up over several calls, acting meanwhile on the verified
%% state it has.
-define(MAX_SLOTS, 5000).
%% Assignments asked of a peer scheduler per request: a busy node builds a
%% page of this size well inside the 300 s a request may wait.
-define(PAGE_SLOTS, 500).
%% Pages of a schedule fetched at once ahead of the one being verified.
-define(FETCH_DEPTH, 4).
%% Slots the scheduler did not sign held at once, waiting on a later slot it
%% did sign (`advance_each/3'); past this the replica stops there. The longest
%% such run on 2026-12-02 was 3,489 slots (WIN on public).
-define(MAX_HELD, 10000).
%% Slots `view/3' verifies and computes between looks at its deadline.
-define(SLICE_SLOTS, 25).
%% The cursor's layout: 2 is the verified and computed stores apart.
-define(LAYOUT, 2).
%% Computed slots between prunes of the computed store.
-define(PRUNE_SLOTS, 100).
%% Confirmations below which this node's Arweave index is not believed.
-define(MIN_DEPTH, 2).
%% Every module PUSD's computation runs: AO-Core's and the Lua VM's by name;
%% a device package's by device, `root' for the device's own module and any
%% other as the packager names it (`lib_' or the root's `dev_<name>_' taken
%% off). `compute_path_is_listed_test_' (`dev_bridge_attestor') computes a
%% PUSD of each Lua device, traces what runs, and fails on a module of
%% HyperBEAM or the Lua VM missing here and from `?OFF_COMPUTE_MODULES'.
-define(COMPUTE_MODULES, [
    % AO-Core: resolution, messages and their IDs, options, the stores the
    % replica computes in and the process state's rows and snapshots.
    ar_tx, ar_wallet, hb_ao, hb_cache, hb_cache_control, hb_committer,
    hb_crypto, hb_device, hb_device_load, hb_device_name, hb_escape, hb_event,
    hb_format, hb_hashpath, hb_hook, hb_link, hb_luerl_gc, hb_maps, hb_message,
    hb_msg_trace, hb_name, hb_opts, hb_path, hb_persistent, hb_phase_timer,
    hb_private, hb_process_view, hb_prometheus, hb_singleton,
    hb_singleton_lexer, hb_singleton_parser, hb_slot_log, hb_state_patch,
    hb_store, hb_store_budget, hb_store_cold, hb_store_lmdb, hb_store_pstate,
    hb_store_retention, hb_store_utils, hb_store_volatile,
    hb_structured_fields, hb_types, hb_uri, hb_util, hb_util_string,
    % The Lua VM.
    luerl, luerl_anno, luerl_comp, luerl_comp_cg, luerl_comp_env,
    luerl_comp_lint, luerl_comp_normalise, luerl_comp_peep, luerl_comp_vars,
    luerl_emul, luerl_heap, luerl_lib, luerl_lib_basic, luerl_lib_bit32,
    luerl_lib_debug, luerl_lib_io, luerl_lib_math, luerl_lib_os,
    luerl_lib_package, luerl_lib_string, luerl_lib_table, luerl_lib_utf8,
    luerl_parse, luerl_scan,
    % Devices. The replica's own options pin result-affecting settings
    % (`execution_opts/3'), so it is on the path; the attestor is not.
    {<<"bridge-attestor@1.0">>, [bridge_replica]},
    {<<"process@1.0">>, [root, process, process_cache, worker]},
    {<<"scheduler@1.0">>, [root, cache, process]},
    {<<"lua@5.3a">>, [root, lib, require, process_asof, process]},
    {<<"lua-patch@1.0">>, [root, patch_exec, process_asof, process]},
    {<<"message@1.0">>, [root]},
    {<<"structured@1.0">>, [root]},
    {<<"httpsig@1.0">>, [root, arweave_common, conv, siginfo]},
    {<<"hmac@1.0">>, [root]}
]).
%% What runs while PUSD computes and computes none of it, so a change to it
%% keeps the computed store:
%%   - `lib_gas_chain' (in `process@1.0'): told of each computed slot after
%%     its state is made (`dev_process'), its reply unused, and for the
%%     replica (`process-delivery' false) it returns before reading anything.
%%   - `match@1.0' and `query@1.0': the node's default `cache-write' hook
%%     (`hb_opts'), which indexes each row written by its recipient. It
%%     writes an index; it reads and changes nothing PUSD computes from.
%%   - `hb_store_offsite_journal' and `hb_file': the journal that mirrors a
%%     store's writes off the box, and file helpers. They place bytes and
%%     compute none. The replica's writes reach them when the node's stores
%%     have a journal (an earlier test's, under eunit-all).
-define(OFF_COMPUTE_MODULES, [
    hb_store_offsite_journal, hb_file,
    {<<"process@1.0">>, [gas_chain]},
    {<<"match@1.0">>, [root]},
    {<<"query@1.0">>, [root, arweave]}
]).

%% @doc `{ok, State, Opts, Info}' with PUSD's state at the last slot this
%% code computed, the options to read it with, and `#{slot, head, stopped}';
%% or `{not_yet, Why}' when no slot has been computed yet. `stopped' is null
%% only when `slot' is the schedule's `head'.
%%
%% `deadline' (monotonic ms, default `infinity') bounds the call: the replica
%% is verified and computed `slice' slots at a time, and no slice after the
%% first starts once the deadline has passed, so a call costs the deadline
%% plus one slice at most, however far behind the replica is. A replica cut short says so in
%% `stopped' and picks up there next call. Without that bound a replica
%% dropped by a new build replayed thousands of slots inside one call, and
%% the attestor whose loop made the call passed nothing for an hour
%% (2026-11-16: every node, after the efbce1663 restart).
view(Pusd, Url, Args = #{ opts := NodeOpts, dir := Dir }) ->
    R = at_low_priority(fun() ->
        catch_up(load(Pusd, Url, NodeOpts, Dir),
            maps:get(slice, Args, ?SLICE_SLOTS), maps:get(deadline, Args, infinity))
    end),
    case R of
        #{ computed := -1 } -> {not_yet, maps:get(stopped, R)};
        #{ computed := C, snapshot := Snap } when C < Snap -> {not_yet, catching_up(R)};
        #{ computed := Slot, opts := ROpts } ->
            Info = #{ slot => Slot, stopped => maps:get(stopped, R),
                head => case maps:get(head, R) of undefined -> null; H -> H end },
            case compute(R, Slot) of
                {ok, State} -> {ok, State, ROpts, Info};
                error -> {not_yet, did_not_compute(Slot)}
            end
    end.

%% Verify and compute `Slice' slots at a time until the replica is caught up
%% or stopped, or `Deadline' has passed. Computing each slice caches its
%% state, so the next slice, or the next call, starts from it.
catch_up(R = #{ proc := undefined }, _Slice, _Deadline) -> R;
catch_up(R, Slice, Deadline) ->
    case slice(R, Slice) of
        {more, R1} ->
            case before(Deadline) of
                true -> catch_up(R1, Slice, Deadline);
                false -> R1#{ stopped := catching_up(R1) }
            end;
        {done, R1} -> R1
    end.

%% One slice: recompute what this code has not computed of what is verified;
%% else verify up to `Slice' more assignments and compute them. `more' when
%% there may be more to do.
slice(R = #{ computed := Computed, slot := Slot }, Slice) when Computed < Slot ->
    computed(R, min(Slot, Computed + Slice));
slice(R, Slice) ->
    case advance(R, Slice) of
        {R1, 0} -> computed(R1, maps:get(slot, R1));
        {R1 = #{ computed := C, slot := S }, _} when C < S ->
            {_, R2} = computed(R1, S),
            {done, R2};
        {R1, _} -> {done, R1}
    end.

%% Compute `Slot' and record it, durably, as this code's. Below a snapshot
%% restored from the cold tier nothing is computed: the slots are verified,
%% and computing resumes from the snapshot.
computed(R = #{ snapshot := Snap }, Slot) when Snap >= Slot ->
    R1 = R#{ computed := Slot },
    ok = write_cursor(R1),
    {more, R1};
computed(R = #{ computed := Before }, Slot) ->
    case compute(R, Slot) of
        {ok, _} ->
            R1 = R#{ computed := Slot },
            ok = write_cursor(R1),
            case Slot div ?PRUNE_SLOTS > Before div ?PRUNE_SLOTS of
                true -> prune(R1);
                false -> ok
            end,
            {more, R1};
        error -> {done, R#{ stopped := did_not_compute(Slot) }}
    end.

did_not_compute(Slot) ->
    <<"PUSD did not compute at slot ", (integer_to_binary(Slot))/binary>>.

before(infinity) -> true;
before(Deadline) -> erlang:monotonic_time(millisecond) < Deadline.

%% Why a replica is not caught up: recomputing what it verified, or behind the
%% schedule's head.
catching_up(#{ computed := Computed, slot := Slot }) when Computed < Slot ->
    <<"catching up: recomputing on this build, slot ", (integer_to_binary(Computed))/binary,
        " of ", (integer_to_binary(Slot))/binary>>;
catching_up(R = #{ slot := Slot }) ->
    Of = case maps:get(head, R) of
        Head when is_integer(Head), Head > Slot -> <<" of ", (integer_to_binary(Head))/binary>>;
        _ -> <<>>
    end,
    <<"catching up to the ", (schedule_name(R))/binary, ": slot ",
        (integer_to_binary(Slot))/binary, Of/binary>>.

schedule_name(#{ scheduler_device := <<"arweave-scheduler@1.0">> }) ->
    <<"canonical Arweave schedule">>;
schedule_name(_) -> <<"schedule">>.

%% PUSD's state at `Slot', or `error'.
compute(#{ proc := Proc, opts := ROpts }, Slot) ->
    case hb_ao:resolve(Proc, #{ <<"path">> => <<"compute">>, <<"slot">> => Slot }, ROpts) of
        {ok, State} -> {ok, State};
        _ ->
            %% Remote Arweave-root nodes expose the slot route as
            %% compute&slot=N. Keep the original resolver first for
            %% local processes, then use the canonical HTTP-shaped
            %% route before declaring the replica unavailable.
            Path = <<"compute&slot=", (integer_to_binary(Slot))/binary>>,
            case hb_ao:resolve(Proc, #{ <<"path">> => Path }, ROpts) of
                {ok, State2} -> {ok, State2};
                _ -> error
            end
    end.

%%% Vouching ------------------------------------------------------------------

%% @doc `Msg' as far as real signatures vouch for it: only its commitments that
%% have a committer, by one of `Committers' (`any': by anyone), and only the
%% keys they commit; `false' when there is no such commitment or any of them
%% fails to verify.
vouched(Msg, Committers, Opts) when is_map(Msg) ->
    Commitments = hb_maps:get(<<"commitments">>, Msg, #{}, Opts),
    Real = maps:filter(fun(_, C) -> real(C, Committers) end,
        case is_map(Commitments) of true -> Commitments; false -> #{} end),
    Only = Msg#{ <<"commitments">> => Real },
    case map_size(Real) > 0 andalso (catch hb_message:verify(Only, all, Opts)) of
        true ->
            {ok, Kept} = hb_message:with_only_committed(Only, Opts),
            Kept;
        _ -> false
    end;
vouched(_, _, _) -> false.

real(#{ <<"committer">> := Committer }, Committers) ->
    Committers =:= any orelse lists:member(hb_committer:uri(Committer), Committers);
real(_, _) -> false.

%% A scheduled message as PUSD receives it: vouched when it carries a
%% signature, unsigned when it carries none; `false' when a signature on it
%% does not verify.
body(Msg, Opts) when is_map(Msg) ->
    Comms = hb_maps:get(<<"commitments">>, Msg, #{}, Opts),
    Signed = is_map(Comms) andalso
        maps:size(maps:filter(fun(_, C) -> real(C, any) end, Comms)) > 0,
    case Signed of
        true -> vouched(Msg, any, Opts);
        false -> hb_message:uncommitted(Msg)
    end;
body(_, _) -> false.

%% A served body as `body/2' vouches for it, or, when a signed ANS-104 item
%% does not verify as served, the same item fetched again from the scheduler
%% as its raw bytes. A HyperBEAM scheduler serves a stored ANS-104 item's
%% `original-tags' (and a nested item's) as `ao:' links inside its
%% commitment, where the codec decodes no link, so the served form of a
%% signed spawn can never verify (2026-11-16: every lane replica stopped at
%% slot 0 after a rebuild, and no lane move reached the root). The raw item
%% is the bytes its signer signed; it is believed only if its own signature
%% verifies and its signed ID is the one the scheduler served, which the
%% scheduler's signature on the assignment already covers.
served_body(RawBody, canonical_arweave, _R, Opts) -> body(RawBody, Opts);
served_body(RawBody, signed_scheduler, #{ url := Url }, Opts) ->
    case body(RawBody, Opts) of
        false -> raw_item(RawBody, Url, Opts);
        Body -> Body
    end.

raw_item(RawBody, Url, Opts) when is_map(RawBody) ->
    Comms = case hb_maps:get(<<"commitments">>, RawBody, #{}, Opts) of
        M when is_map(M) -> M;
        _ -> #{}
    end,
    IDs = [ID || {ID, C} <- maps:to_list(Comms), real(C, any), ?IS_ID(ID),
        maps:get(<<"commitment-device">>, C, none) =:= <<"ans104@1.0">>],
    case IDs of
        [ID] ->
            try
                {ok, Item} = hb_http:get(Url,
                    #{ <<"path">> => <<"/", ID/binary>>, <<"accept">> => <<"application/ans104">> },
                    Opts#{ <<"http-client">> => httpc, <<"protocol">> => http2 }),
                case vouched(hb_cache:ensure_all_loaded(Item, Opts), any, Opts) of
                    false -> false;
                    Vouched ->
                        case hb_message:id(Vouched, signed, Opts) of
                            ID -> Vouched;
                            _ -> false
                        end
                end
            catch _:_ -> false
            end;
        _ -> false
    end;
raw_item(_, _, _) -> false.

%%% The replica -----------------------------------------------------------------

%% @doc Delete from the computed store every state but the newest snapshots
%% and the newest slots (`hb_store_retention', at keep-seconds 0 and no
%% checkpoint tiers): what the attestor and a follower act on is the head,
%% and a call resumes from the newest snapshot. Every 1 MB PUSD lane slot was
%% kept forever before, ~95% of each attestor's store (audit 2026-11-21).
%% Never fails the replica: a prune that fails is logged and tried again.
prune(#{ opts := ROpts, pusd := Pusd }) ->
    try hb_store_retention:retain(ROpts#{
            <<"store-retention-keep-seconds">> => 0,
            <<"store-retention-full-keep-seconds">> => 0,
            <<"store-retention-policy">> => [],
            <<"store-retention-checkpoint-tiers">> => [],
            <<"store-retention-checkpoints">> => 2,
            <<"store-retention-recent-slots">> => 2,
            <<"store-retention-max-cpu-pct">> => 100 }) of
        #{ status := ok } ->
            % The newest snapshot to the cold tier, so a wiped or new node
            % starts from it (`hb_store_cold'); off this call.
            [Computed | _] = maps:get(<<"process-store">>, ROpts),
            hb_store_cold:ship_replica(Pusd, Computed, ROpts);
        Other -> ?event(warning, {replica_prune_skipped, Pusd, Other}), ok
    catch C:E -> ?event(warning, {replica_prune_failed, Pusd, {C, E}}), ok
    end.

load(Pusd, Url, NodeOpts, Dir) ->
    load(Pusd, Url, NodeOpts, Dir, drop).

%% @doc `load/4', saying what becomes of states that other code computed
%% (another compute key): `drop' them and recompute (the attestor), or
%% `keep' them. What was verified is never dropped for that either way.
%% `dev_scheduler_follower' keeps them: the outbox entries it indexed from
%% that store are kept in the node's own store across builds and believed as
%% they are, so a recompute re-derives nothing the index acts on. It only
%% held back every push of the followed process until the replay of its
%% whole history ended, after every node upgrade (2026-11-16).
load(Pusd, Url, NodeOpts, Dir, OnOtherBuild) ->
    Base = <<Dir/binary, "/", Pusd/binary>>,
    Verified = lmdb(Base),
    Computed = lmdb(<<Base/binary, ".computed">>),
    Cursor = <<Base/binary, ".cursor.json">>,
    Key = compute_key(NodeOpts),
    ok = filelib:ensure_dir(binary_to_list(<<Base/binary, "/">>)),
    ok = filelib:ensure_dir(binary_to_list(<<Base/binary, ".computed/">>)),
    ComputedTo = same_compute(Cursor, Key, Verified, Computed, OnOtherBuild),
    ok = hb_store:start([Verified, Computed]),
    % What was verified follows the node's own schedule rules: shipped to the
    % cold tier and gone locally below the hot window once its copy is proven
    % (`hb_store_cold'). An old slot, for a recompute after a compute change, is
    % read back from the share.
    ok = hb_store_cold:register_source(Verified),
    % Nothing computed here: start from this build's newest replica snapshot
    % on the cold tier, if there is one (`hb_store_cold').
    % A follower never does (`replica-restore' false): it needs every slot
    % after its index computed, not a state past them.
    case ComputedTo =:= -1 andalso newest_snapshot(Computed, Pusd) =:= -1
            andalso hb_opts:get(<<"replica-restore">>, true, NodeOpts) =/= false of
        true -> _ = hb_store_cold:restore_replica(Pusd, Computed, NodeOpts, -1);
        false -> ok
    end,
    ROpts =
        (execution_opts(NodeOpts, Verified, Computed))#{
            <<"process-as-of-source">> =>
                as_of_source(NodeOpts, as_of_dir(Dir), fun(_) -> Url end)
        },
    R = #{ pusd => Pusd, url => Url, opts => ROpts, http => NodeOpts,
        verified => Verified, cursor => Cursor, compute => Key,
        proc => undefined, schedulers => [], scheduler_device => <<"scheduler@1.0">>,
        slot => -1, chain => Pusd, last => none, computed => -1, head => undefined,
        stopped => null, snapshot => newest_snapshot(Computed, Pusd) },
    R1 = #{ slot := Slot } = resume(process(R)),
    R1#{ computed := min(Slot, ComputedTo) }.

lmdb(Name) -> #{ <<"store-module">> => hb_store_lmdb, <<"name">> => Name }.

%%% Reading other processes as of a slot -------------------------------------

%% Where a replica keeps the replicas of the processes it reads.
as_of_dir(Dir) ->
    case binary:longest_common_suffix([Dir, <<"/asof">>]) of
        5 -> Dir;
        _ -> <<Dir/binary, "/asof">>
    end.

%% @doc What a replica reads of another process while it computes a slot
%% (`lib_process_asof'): only what it verified of it, in a replica of that
%% process under `Dir', from the scheduler `UrlFor(Target)' names. The same
%% verification as this replica's own: each assignment its scheduler signed,
%% in the chain; nothing the URL says is believed.
as_of_source(NodeOpts, Dir, UrlFor) ->
    Get = fun(Target) -> as_of_replica(Target, NodeOpts, Dir, UrlFor) end,
    #{
        tag => {replica, Dir},
        definition =>
            fun(Target) ->
                case Get(Target) of
                    undefined -> not_found;
                    #{ proc := undefined, stopped := Why } ->
                        {not_yet, as_of_why(Target, Why)};
                    #{ proc := Proc } -> {ok, Proc}
                end
            end,
        head =>
            fun(Target, T, _Same) ->
                case Get(Target) of
                    undefined -> -1;
                    R -> as_of_head(Target, T, R, Dir)
                end
            end,
        timestamp =>
            fun(Target, S) ->
                #{ opts := ROpts, scheduler_device := Device } = Get(Target),
                {ok, A} = hb_cache:read(slot_path(Target, S, Device), ROpts),
                hb_util:int(hb_maps:get(<<"timestamp">>,
                    hb_cache:ensure_all_loaded(A, ROpts), 0, ROpts))
            end,
        state =>
            fun(Target, N) ->
                case compute(Get(Target), N) of
                    {ok, State} -> {ok, State};
                    error -> {not_yet, did_not_compute(N)}
                end
            end
    }.

%% The replica of `Target' this process holds, loaded once.
as_of_replica(Target, NodeOpts, Dir, UrlFor) ->
    Key = {?MODULE, as_of, Dir, Target},
    case get(Key) of
        undefined ->
            case UrlFor(Target) of
                undefined -> undefined;
                Url ->
                    R = load(Target, Url, NodeOpts, Dir, keep),
                    put(Key, R),
                    R
            end;
        R -> R
    end.

%% The last slot `Target''s replica verified, once that is enough to read it
%% as of `T': it holds a slot stamped at or after `T', or it is at the head of
%% the schedule. Verifies further until then; `{not_yet, Why}' when it cannot.
as_of_head(Target, T, R = #{ slot := Slot }, Dir) ->
    Stamp = fun(S) ->
        {ok, A} = hb_cache:read(slot_path(Target, S, maps:get(scheduler_device, R)),
            maps:get(opts, R)),
        hb_util:int(hb_maps:get(<<"timestamp">>,
            hb_cache:ensure_all_loaded(A, maps:get(opts, R)), 0, maps:get(opts, R)))
    end,
    AtHead = maps:get(head, R) =/= undefined andalso Slot >= maps:get(head, R)
        andalso maps:get(stopped, R) =:= null,
    case Slot >= 0 andalso Stamp(Slot) >= T of
        true -> Slot;
        false when AtHead -> Slot;
        false ->
            % A page at a time: the slot read is usually near the start of
            % what is left (a market read at its listing, slot 1 of 9,000).
            {R1 = #{ slot := Slot1 }, _} = advance(R, ?PAGE_SLOTS),
            put({?MODULE, as_of, Dir, Target}, R1),
            case Slot1 > Slot of
                true -> as_of_head(Target, T, R1, Dir);
                false ->
                    case maps:get(stopped, R1) of
                        null -> Slot1;
                        Why -> {not_yet, as_of_why(Target, Why)}
                    end
            end
    end.

as_of_why(Target, Why) when is_binary(Why) ->
    <<"reading ", Target/binary, ": ", Why/binary>>;
as_of_why(Target, _) ->
    <<"reading ", Target/binary, ": not available yet">>.

%% The newest snapshot slot in a computed store, or -1.
newest_snapshot(Computed, Pusd) ->
    case hb_store:list([Computed], <<"pstate/", (hb_util:human_id(Pusd))/binary, "/s">>, #{}) of
        {ok, Names} ->
            lists:max([-1 | [ I || N <- Names, I <- [catch binary_to_integer(N)], is_integer(I) ]]);
        _ -> -1
    end.

%% @doc The compute key of this node: a hash of `?LAYOUT' and the object code
%% of every module in `?COMPUTE_MODULES', as loaded here. A module of AO-Core
%% or the Lua VM is its `module_info(md5)'. A packaged device's module is
%% named for its package, whose hash covers every file in it (`hb_packager'),
%% so its `module_info(md5)' changes with any of them: `process@1.0' carries
%% the gas libraries, `scheduler@1.0' the uploader. It is its object code
%% with that hash taken out (`packaged_code/3'). Computed once per set of
%% loaded modules.
compute_key(Opts) ->
    Modules = compute_modules(Opts),
    Memo = {?MODULE, compute_key, Modules},
    case persistent_term:get(Memo, undefined) of
        undefined ->
            Key = hb_util:encode(crypto:hash(sha256, term_to_binary([?LAYOUT |
                [ {Name, code(Mod, Opts)} || {Name, Mod} <- lists:sort(Modules) ]]))),
            persistent_term:put(Memo, Key),
            Key;
        Key -> Key
    end.

%% @doc `?COMPUTE_MODULES' as `{Name, Module}': the name it is listed by,
%% and the module loaded here (`{unresolved, Device}' for a device this node
%% cannot load, which then computes nothing either).
compute_modules(Opts) -> resolve_modules(?COMPUTE_MODULES, Opts).

resolve_modules(List, Opts) ->
    lists:flatmap(
        fun({Device, Parts}) ->
                Root = case hb_device_load:reference(Device, Opts) of
                    {ok, Mod} when is_atom(Mod) -> Mod;
                    _ -> {unresolved, Device}
                end,
                [ {{Device, Part}, packaged_module(Root, Part)} || Part <- Parts ];
           (Mod) -> [{Mod, Mod}]
        end,
        List).

packaged_module(Root = {unresolved, _}, _) -> Root;
packaged_module(Root, root) -> Root;
packaged_module(Root, Part) ->
    binary_to_atom(<<(atom_to_binary(Root))/binary, "__", (atom_to_binary(Part))/binary>>).

code(Root = {unresolved, _}, _Opts) -> Root;
code(Mod, Opts) ->
    case code:ensure_loaded(Mod) of
        {module, Mod} ->
            case hb_device_name:parts(Mod) of
                not_generated -> Mod:module_info(md5);
                Parts -> packaged_code(Mod, element(2, Parts), Opts)
            end;
        _ -> missing
    end.

%% A packaged module's object code without its package's hash: its atoms,
%% code, strings, imports, exports, funs and literals (uncompressed), every
%% occurrence of the hash (in its own name, its package's names and their
%% literals) removed, and each fun's `OldUniq' left out, a hash the compiler
%% derives that can carry those names. Read from the archive the preloaded
%% store holds; a module loaded from anywhere else is its `module_info(md5)',
%% which a change to any file of its package changes.
packaged_code(Mod, Hash, Opts) ->
    case archived_beam(Mod, Opts) of
        {ok, Beam} -> beam_code(Beam, Hash);
        _ -> Mod:module_info(md5)
    end.

beam_code(Beam, Hash) ->
    {ok, {_, Chunks}} = beam_lib:chunks(Beam,
        ["AtU8", "Code", "StrT", "ImpT", "ExpT", "FunT", "LitT"], [allow_missing_chunks]),
    crypto:hash(sha256, [ [Id, binary:replace(neutral(Id, Bin), Hash, <<>>, [global])]
        || {Id, Bin} <- Chunks, is_binary(Bin) ]).

neutral("LitT", <<0:32, Literals/binary>>) -> Literals;
neutral("LitT", <<_:32, Compressed/binary>>) -> zlib:uncompress(Compressed);
neutral("FunT", <<N:32, Funs/binary>>) ->
    <<N:32, << <<Fun:20/binary>> || <<Fun:20/binary, _OldUniq:32>> <= Funs >>/binary>>;
neutral(_, Bin) -> Bin.

%% The BEAM of a packaged module, from the implementation archive the
%% preloaded store holds for its package.
archived_beam(Mod, Opts) ->
    Root = atom_to_binary(hb_device_name:root(Mod)),
    PreOpts = Opts#{ <<"store">> => hb_device_load:store(Opts), <<"cache-read-mode">> => raw },
    try
        {ok, IDs} = hb_cache:match(#{ <<"module-name">> => Root }, PreOpts),
        hd([ {ok, Beam}
            || ID <- IDs,
               {ok, Impl} <- [hb_cache:read(ID, PreOpts)],
               hb_maps:get(<<"module-name">>, Impl, undefined, PreOpts) =:= Root,
               {ok, Modules, _} <- [hb_device_archive:contents(
                   hb_maps:get(<<"body">>, Impl, undefined, PreOpts))],
               {M, _, Beam} <- Modules, M =:= Mod ])
    catch _:_ -> not_found
    end.

%% The last slot this code computed (-1: none), before the stores are opened.
%% A cursor of this layout written under another compute key drops the
%% computed store and keeps what was verified; the cursor then names this
%% key, so a halt after that recomputes from what the computed store holds.
%% A cursor with no compute key (one a build-keyed node wrote) is another
%% key. Any other cursor drops both stores, then the cursor, so a halt
%% between drops again. `keep' drops nothing: the computed store is used as
%% it stands, and a store from before the two stores stays readable beneath
%% it as the verified one.
same_compute(Cursor, _Key, _Verified, _Computed, keep) ->
    case catch hb_json:decode(element(2, {ok, _} = file:read_file(Cursor))) of
        C = #{ <<"layout">> := ?LAYOUT } -> hb_util:int(maps:get(<<"computed">>, C, -1));
        _ -> -1
    end;
same_compute(Cursor, Key, Verified, Computed, drop) ->
    case file:read_file(Cursor) of
        {error, enoent} -> -1;
        {ok, Bin} ->
            case catch hb_json:decode(Bin) of
                C = #{ <<"layout">> := ?LAYOUT, <<"compute">> := Key } ->
                    hb_util:int(maps:get(<<"computed">>, C, -1));
                C = #{ <<"layout">> := ?LAYOUT } ->
                    ok = hb_store:reset([Computed]),
                    ok = write_durably(Cursor, hb_json:encode((maps:remove(<<"build">>, C))#{
                        <<"compute">> => Key, <<"computed">> => -1 })),
                    -1;
                _ -> drop(Cursor, [Verified, Computed])
            end;
        _ -> drop(Cursor, [Verified, Computed])
    end.

drop(Cursor, Stores) ->
    ok = hb_store:reset(Stores),
    ok = file:delete(Cursor),
    -1.

%% @doc Run `Fun' at low priority, and put the caller's priority back. A
%% replica's catch-up recomputes a ledger's history on its own (a change to
%% the code that computes it drops the computed store, `same_compute/5'): on
%% Paralith a lane replica recomputing PUSD L1 from slot ~10,000 toward
%% ~45,500 after a roll was a fifth of the node's execution CPU and competed
%% slot for slot with the live ones (round trip p95 1.93 -> 2.56 s, push
%% 0.47 -> 2.76 s). At low priority it takes what the live slots leave.
at_low_priority(Fun) ->
    Prev = process_flag(priority, low),
    try Fun()
    after process_flag(priority, Prev)
    end.

%% @doc Replayed code gets the same key isolation as public HTTP execution.
%% The attestor retains its signing keys outside the foreign Lua environment.
%% Computing writes to the computed store; what was verified is read beneath
%% it. An Arweave schedule is read from this node's own index (`index_stores/2').
execution_opts(NodeOpts, Verified, Computed) ->
    (maps:without(?NODE_KEY_OPTS ++ ?NODE_POLICY_OPTS ++ [<<"hashpath">>, <<"lua-device-preload">>],
        NodeOpts))#{
        <<"store">> => [Computed, Verified],
        <<"scheduler-store">> => [Verified],
        <<"arweave-scheduler-store">> => index_stores(NodeOpts, Verified),
        <<"process-store">> => [Computed],
        % A replica is computed by calls for one slot, with no worker to hold
        % the VM between them, so a call resumes from the newest stored VM
        % snapshot. Without one at the slot each call computed, every slice
        % replayed from the last interval snapshot (`process-snapshot-slots'
        % 1000 on our nodes): from slot 0, for any process younger than that.
        % The follower indexing slot N replayed N mod 1000 slots: 0.07 slots/s
        % at 140 ms a slot (2026-11-16).
        <<"process-snapshot-target">> => true,
        <<"process-workers">> => false,
        <<"spawn-worker">> => false,
        <<"process-worker-spawn">> => false,
        % A slot of a patch device is stored as its delta, and a full state
        % only at a checkpoint (the slice's end, with its snapshot). Without
        % it every replayed slot was a full row: PUSD's L1 ledger, ~700 KB of
        % state, wrote 36,818 of them in 45 h on Paralith (25.7 GB, 39 ms a
        % slot to encode and store; 2026-11-28). The hot cache and the
        % published view are node-wide and keyed by process ID alone, so the
        % replica keeps out of both: it never reads the node's own state of a
        % process as its computation, nor lends the node its own. Its
        % checkpoints are written in the slot, so the next call finds the
        % snapshot it resumes from.
        <<"process-delta-cache">> => true,
        <<"process-hot-cache-slots">> => 0,
        <<"process-now-view">> => false,
        <<"process-async-checkpoints">> => false,
        <<"process-now-from-cache">> => false,
        <<"scheduler-lookahead">> => false,
        <<"scheduler-follow-redirects">> => false,
        <<"await-inprogress">> => false,
        % The replica's stores are its own: what it computes is never the
        % node's to deliver, and the node's deliverer is never started or
        % notified from here (`lib_process_delivery').
        <<"process-delivery">> => false,
        % Every state a row of its own namespace, the only rows `prune/1'
        % may delete.
        <<"process-state-blobs">> => true,
        % Result-affecting options, pinned to what our nodes run
        % (paralith-mono infra/nodes/node-config.v011.json).
        <<"lua-patch-invalid-patches">> => <<"drop">>,
        <<"lua-device-sandbox">> => []
    }.

%% The stores this node's `~arweave-scheduler@1.0' keeps its index in: the
%% blocks it verified and the schedules it materialized from them. That index
%% is the one exception to the replica's own stores: it is chain data this
%% node's sync verified (recomputed `indep_hash' and `tx_root'), not PUSD
%% state any build computed, so a new build has nothing to recompute in it.
%% Kept in the replica's store it was dropped with every build and re-walked
%% from the anchor through a rate-limited gateway: the root replica sat at
%% slot 7 of 207 for hours after each upgrade (2026-11-16). Only a store the
%% node names for its index, either spelling, is shared; never a default,
%% which `hb_opts:get' fell through to and killed the start hook's attestor
%% loop (start_hook_test). A node that names none keeps it in the replica's
%% verified store.
index_stores(NodeOpts, Verified) ->
    case maps:get(<<"arweave-scheduler-store">>, NodeOpts,
            maps:get(arweave_scheduler_store, NodeOpts, not_found)) of
        Index when is_list(Index), Index =/= [] -> Index;
        Index when is_map(Index) -> [Index];
        _ -> [Verified]
    end.

stores(Store) when is_map(Store) -> [Store];
stores(Stores) when is_list(Stores) -> Stores;
stores(_) -> [].

%% Options to read an Arweave assignment with: the replica's stores, then the
%% node's index, which holds the transaction headers it verified.
index_read_opts(ROpts) ->
    ROpts#{ <<"store">> => stores(hb_opts:get(store, [], ROpts))
        ++ stores(hb_opts:get(arweave_scheduler_store, [], ROpts)) }.

replica_does_not_lend_its_validator_key_test() ->
    hb:init(),
    Store = hb_test_utils:test_store(),
    Privileged = #{<<"priv-wallet">> => ar_wallet:new(), <<"store">> => [Store],
        <<"cache-control">> => [<<"no-cache">>, <<"no-store">>],
        <<"identities">> => #{<<"validator">> => ar_wallet:new()}},
    Restricted = execution_opts(Privileged, Store, Store),
    ?assertNot(maps:is_key(<<"priv-wallet">>, Restricted)),
    ?assertNot(maps:is_key(<<"identities">>, Restricted)),
    Script = <<
        "function attempt()\n",
        " local ok, count = pcall(function()\n",
        "  local status, signed = ao.resolve({device='message@1.0'},\n",
        "   {path='commit', ['message-subject']='payload',\n",
        "    payload={action='Root-Approve'}, ['commitment-device']='httpsig@1.0', type='signed'})\n",
        "  if status == 'ok' then return #ao.signers(signed) end\n",
        "  return 0\n",
        " end)\n",
        " return ok and count or 0\n",
        "end\n",
        "function read_value() return ao.get('value', {value='available'}) end"
    >>,
    Base = #{<<"device">> => <<"lua@5.3a">>, <<"module">> =>
        #{<<"content-type">> => <<"application/lua">>, <<"body">> => Script}},
    ?assertEqual({ok, 1}, hb_ao:resolve(Base, <<"attempt">>, Privileged)),
    Denied = hb_ao:resolve(Base, <<"attempt">>, Restricted),
    case Denied of
        {ok, 0} -> ok;
        {failure, #{<<"status">> := 500, <<"body">> := Error}} ->
            % A denied commit may fail while the Lua boundary encodes the
            % host's error tuple. It must specifically be a commit refusal.
            ?assertNotEqual(nomatch, binary:match(Error, <<"cannot_commit">>));
        _ -> ?assertEqual({ok, 0}, Denied)
    end,
    ?assertEqual({ok, <<"available">>}, hb_ao:resolve(Base, <<"read_value">>, Restricted)).

%% The process, stored or fetched, as far as a real signature vouches for it,
%% and only if that is PUSD.
process(R = #{ pusd := Pusd, url := Url, opts := ROpts, http := Opts, verified := Verified }) ->
    Candidates = [
        fun() -> {ok, P} = hb_cache:read(Pusd, ROpts), hb_cache:ensure_all_loaded(P, ROpts) end,
        fun() -> {ok, P} = hb_cache:read(Pusd, Opts), hb_cache:ensure_all_loaded(P, Opts) end,
        fun() ->
            {ok, P} = hb_http:get(Url, <<"/", Pusd/binary>>, Opts),
            hb_cache:ensure_all_loaded(P, Opts)
        end
    ],
    case first_process(Candidates, Pusd, Opts) of
        undefined -> R#{ stopped := <<"PUSD's process is not available yet">> };
        Proc ->
            VOpts = ROpts#{ <<"store">> => [Verified] },
            case copy_module(Proc, Opts, VOpts) of
                ok ->
                    {ok, _} = hb_cache:write(Proc, VOpts),
                    SchedulerDevice = hb_maps:get(
                        <<"scheduler-device">>, Proc, <<"scheduler@1.0">>, ROpts),
                    R#{ proc := replica_process(Proc, SchedulerDevice),
                        schedulers := schedulers(Proc, ROpts),
                        scheduler_device := SchedulerDevice };
                _ -> R#{ stopped := <<"PUSD's module is not available yet">> }
            end
    end.

copy_module(Proc, SourceOpts, ReplicaOpts) ->
    case hb_maps:get(<<"module">>, Proc, none, SourceOpts) of
        ModuleID when is_binary(ModuleID), byte_size(ModuleID) =:= 43 ->
            case hb_cache:read(ModuleID, SourceOpts) of
                {ok, RawModule} ->
                    Module = hb_cache:ensure_all_loaded(RawModule, SourceOpts),
                    case catch hb_message:verify(Module, all, SourceOpts) of
                        true ->
                            case hb_cache:write(Module, ReplicaOpts) of
                                {ok, _} -> ok;
                                Error -> Error
                            end;
                        _ -> {error, invalid_module_signature}
                    end;
                Error -> Error
            end;
        _ -> ok
    end.

%% The replica has already verified and copied each assignment into its own
%% local scheduler store. Preserve the signed process as identity, but execute
%% that isolated copy through `scheduler@1.0'; it intentionally has no global
%% Arweave sync record and performs no network scheduling of its own.
replica_process(Proc, <<"arweave-scheduler@1.0">>) ->
    Proc#{
        <<"process">> => Proc,
        <<"scheduler-device">> => <<"scheduler@1.0">>
    };
replica_process(Proc, _) -> Proc.

%% @doc Process `Pid' as its spawn's own signature vouches for it: from this
%% node's store, else as `Url' serves it; `undefined' when neither verifies
%% as that id.
spawned(Pid, Url, Opts) ->
    first_process([
        fun() -> {ok, P} = hb_cache:read(Pid, Opts), hb_cache:ensure_all_loaded(P, Opts) end,
        fun() ->
            {ok, P} = hb_http:get(Url, <<"/", Pid/binary>>, Opts),
            hb_cache:ensure_all_loaded(P, Opts)
        end
    ], Pid, Opts).

first_process([], _Pusd, _Opts) -> undefined;
first_process([Get | Rest], Pusd, Opts) ->
    Vouched = vouched(catch Get(), any, Opts),
    case Vouched =/= false andalso (catch hb_message:id(Vouched, all, Opts)) of
        Pusd -> Vouched;
        _ -> first_process(Rest, Pusd, Opts)
    end.

%% Pick up at the cursor if it names what the store holds; otherwise start
%% over from slot 0.
resume(R = #{ proc := undefined }) -> R;
resume(R = #{ cursor := File, pusd := Pusd, opts := ROpts,
        scheduler_device := SchedulerDevice }) ->
    try
        {ok, Bin} = file:read_file(File),
        #{ <<"slot">> := Slot, <<"chain">> := Chain, <<"last">> := Last } = hb_json:decode(Bin),
        {ok, A} = hb_cache:read(slot_path(Pusd, Slot, SchedulerDevice), ROpts),
        Last = hb_message:id(hb_cache:ensure_all_loaded(A, ROpts), signed, ROpts),
        R#{ slot := Slot, chain := Chain, last := Last }
    catch _:_ -> R
    end.

%% Accept assignments until one fails, the scheduler has no more, or this
%% call's share is used.
forward(R) -> forward(R, ?MAX_SLOTS).

%% @doc `forward/1', at most `Max' assignments.
forward(R = #{ proc := undefined }, _Max) -> R;
forward(R, Max) ->
    case advance(R, Max) of
        {R1, 0} -> R1#{ stopped := catching_up(R1#{ computed := maps:get(slot, R1) }) };
        {R1, _} -> R1
    end.

%% Accept up to `Left' assignments: `{R, LeftOver}', and a left-over of 0
%% means the share was used up before the schedule was. Left over, `stopped'
%% says why: null only when the replica is at the schedule's head.
%%
%% A slot the scheduler did not sign is held, not accepted, and takes
%% nothing of the share: it is accepted with the first later slot the
%% scheduler did sign, whose `base-hashpath' commits to it through the chain.
%% Public's scheduler assigned thousands of slots of YAP and WIN unsigned
%% (2026-11-29), each chained into a signed one after it. Held slots are
%% memory only: a call that ends with some starts from the cursor again.
advance(R, Left) ->
    {R1, Rest} = advance_pages(R, Left),
    {cancel_prefetch(R1), Rest}.

advance_pages(R, 0) -> {R, 0};
advance_pages(R = #{ slot := Slot }, Left) ->
    Pos = Slot + length(held(R)),
    Max = min(Left, ?PAGE_SLOTS),
    {Page, R0} = page(R, Pos + 1, Max),
    case Page of
        {error, Why} -> {R0#{ stopped := Why }, Left};
        {Head, []} when Pos >= Head ->
            {R0#{ head := Head, stopped := waiting_on_signature(R0) }, Left};
        {Head, []} ->
            % The source holds slots it did not hand over: behind, not done.
            R1 = R0#{ head := Head },
            {R1#{ stopped := catching_up(R1#{ computed := Slot }) }, Left};
        {Head, As} ->
            % The next pages are on their way while this one is verified,
            % `?FETCH_DEPTH' at once: a scheduler answers a page in its own
            % time (public: 60-120 s for 500 of Nacurl's slots, 2026-12-13),
            % and verifying is a small part of it. Only pages this call will
            % verify are fetched.
            R1 = prefetch(R0#{ head := Head }, Pos + 1 + length(As), Left - length(As)),
            advance_each(As, R1, Left)
    end.

%% The page from `From', at most `Max' slots: the first prefetched one when
%% it starts there, else (every prefetch dropped) fetched now. `{Page, R}'.
page(R, From, Max) ->
    case maps:get(prefetch, R, []) of
        [{From, Pid, Ref} | Rest] ->
            Page =
                receive
                    {Ref, Fetched} -> erlang:demonitor(Ref, [flush]), Fetched;
                    {'DOWN', Ref, process, Pid, Why} -> unavailable(maps:get(pusd, R), From, Max, Why)
                end,
            {first(Page, Max), R#{ prefetch => Rest }};
        _ ->
            R1 = cancel_prefetch(R),
            {fetch(R1, From, Max), R1}
    end.

first({Head, As}, Max) when is_list(As), length(As) > Max -> {Head, lists:sublist(As, Max)};
first(Page, _Max) -> Page.

%% Keep pages `From' on in flight, `?PAGE_SLOTS' each, as many as `Left'
%% still needs and at most `?FETCH_DEPTH', within the schedule's head.
prefetch(R = #{ head := Head }, From, Left) ->
    Queued = maps:get(prefetch, R, []),
    Next = case Queued of [] -> From; _ -> element(1, lists:last(Queued)) + ?PAGE_SLOTS end,
    Want = min(?FETCH_DEPTH, (max(0, Left) + ?PAGE_SLOTS - 1) div ?PAGE_SLOTS),
    case length(Queued) < Want andalso Next =< Head of
        false -> R;
        true -> prefetch(R#{ prefetch => Queued ++ [spawn_fetch(R, Next)] }, From, Left)
    end;
prefetch(R, _From, _Left) -> R.

spawn_fetch(R, From) ->
    Owner = self(),
    Fetch = maps:without([prefetch], R),
    {Pid, Ref} = spawn_monitor(fun() ->
        Page = fetch(Fetch, From, ?PAGE_SLOTS),
        receive {go, Ref} -> Owner ! {Ref, Page} end
    end),
    Pid ! {go, Ref},
    {From, Pid, Ref}.

%% Fetches no page will use: stopped, and nothing of them left in the mailbox.
cancel_prefetch(R = #{ prefetch := Queued }) ->
    lists:foreach(
        fun({_, Pid, Ref}) ->
            erlang:demonitor(Ref, [flush]),
            exit(Pid, kill),
            receive {Ref, _} -> ok after 0 -> ok end
        end,
        Queued),
    maps:remove(prefetch, R);
cancel_prefetch(R) -> R.

advance_each([], R, Left) -> advance_pages(R, Left);
advance_each(_, R, 0) -> {R, 0};
advance_each([A | Rest], R = #{ slot := Slot, chain := Chain }, Left) ->
    Held = held(R),
    Tip = case Held of [] -> Chain; [{_, _, After} | _] -> After end,
    Pos = Slot + length(Held),
    case step(A, R#{ slot := Pos, chain := Tip }) of
        {ok, Kept, Id} ->
            Accepted = lists:foldl(fun({K, I, _}, Acc) -> accept(K, I, Acc) end,
                R#{ held => [] }, lists:reverse([{Kept, Id, none} | Held])),
            advance_each(Rest, Accepted, max(0, Left - length(Held) - 1));
        {held, Kept, Id} when length(Held) < ?MAX_HELD ->
            advance_each(Rest, R#{ held => [{Kept, Id, next_chain(R, Tip, Id)} | Held] }, Left);
        {held, _, _} -> stop(R, Slot + 1, <<"assignment not signed by the scheduler">>, Left);
        {refused, Why} -> stop(R, Pos + 1, Why, Left)
    end.

held(R) -> maps:get(held, R, []).

waiting_on_signature(R = #{ slot := Slot }) ->
    case held(R) of
        [] -> null;
        _ -> <<"waiting for the scheduler's signature over slot ",
            (integer_to_binary(Slot + 1))/binary>>
    end.

stop(R, Slot, Why, Left) ->
    ?event(bridge, {replica_stopped, Slot, Why}),
    {R#{ stopped := <<Why/binary, " at slot ", (integer_to_binary(Slot))/binary>> }, Left}.

%% @doc `{Head, Assignments}': the schedule's head as its source states it, and
%% up to `Max' of its assignments from `From' on; or `{error, Why}'.
%%
%% Arweave ordering is constructed locally from confirmed blocks. A peer's
%% unsigned assignment metadata is never proof of inclusion, finality or order.
%% This node's `~arweave-scheduler@1.0' already builds that order for PUSD
%% (`arweave-scheduler-follow-processes'), from blocks it verified: the
%% replica reads it, and checks each assignment against the verified block it
%% names (`step/3'). It used to sync a second index into its own store, from
%% the rollout height on, through the same rate-limited gateway as the first:
%% after every store drop the root's replica took hours to reach slots the
%% node had materialized long before (2026-11-16: slot 55 an hour after a
%% restart, against 216; slot 55 sat 929 blocks below slot 56).
fetch(#{pusd := Pusd, scheduler_device := <<"arweave-scheduler@1.0">>, opts := Opts,
        http := NodeOpts}, From, Max) ->
    Depth = hb_util:int(hb_opts:get(arweave_scheduler_confirmation_depth, ?MIN_DEPTH, NodeOpts)),
    case Depth >= ?MIN_DEPTH andalso lib_arweave_scheduler_blocks:read_head(Pusd, Opts) of
        false -> {error, <<"this node's Arweave index confirms too few blocks">>};
        {ok, Head} -> {Head, canonical(Pusd, From, min(Head, From + Max - 1), Opts)};
        _ -> {error, <<"PUSD's Arweave schedule is not materialized on this node">>}
    end;
%% The signed assignments a conventional scheduler serves from `From' on, at
%% most `Max': asking for all of them re-sent the whole rest of the schedule
%% for every slice. Its head is the last it served, or past it while it says
%% the schedule continues or it filled the page asked for.
fetch(#{ pusd := Pusd, url := Url, http := Opts }, From, Max) ->
    Path = <<"/", Pusd/binary, "~process@1.0/schedule?from=", (integer_to_binary(From))/binary,
        "&to=", (integer_to_binary(From + Max - 1))/binary>>,
    case catch hb_http:get(Url, Path, Opts#{ <<"http-client">> => httpc, <<"protocol">> => http2 }) of
        {ok, Res} ->
            GetOpts = Opts#{ <<"hashpath">> => ignore },
            case catch hb_cache:ensure_all_loaded(
                    hb_ao:get(<<"assignments">>, Res, #{}, GetOpts), Opts) of
                As when is_map(As) ->
                    Served = [{N, A} || {N, A} <- lists:keysort(1,
                            [{catch hb_util:int(K), V} || {K, V} <- maps:to_list(As)]),
                        is_integer(N), N >= From],
                    Last = lists:max([From - 1 | [N || {N, _} <- Served]]),
                    More = length(Served) >= Max orelse
                        hb_util:atom(hb_ao:get(<<"continues">>, Res, false, GetOpts)) =:= true,
                    {case More of true -> Last + 1; false -> Last end, [A || {_, A} <- Served]};
                Other -> unavailable(Pusd, From, Max, {assignments, Other})
            end;
        Other -> unavailable(Pusd, From, Max, Other)
    end.

%% A page that could not be read: logged, and stopped with the reason, so a
%% replica stuck behind a failing peer says what is failing.
unavailable(Pusd, From, Max, Why) ->
    Reason = fetch_reason(Why),
    ?event(warning, {replica_fetch_failed, {pusd, Pusd}, {from, From}, {max, Max},
        {reason, Reason}}),
    {error, <<"PUSD's schedule is unavailable: ", Reason/binary>>}.

fetch_reason({_, #{ <<"status">> := Status }}) when is_integer(Status) ->
    <<"status ", (integer_to_binary(Status))/binary>>;
fetch_reason({'EXIT', {Reason, _Stack}}) -> fetch_reason(Reason);
fetch_reason(Other) ->
    Bin = iolist_to_binary(io_lib:format("~0p", [Other])),
    binary:part(Bin, 0, min(200, byte_size(Bin))).

%% This node's materialized assignments `From'..`To', up to the first it does
%% not hold.
canonical(_Pusd, From, To, _Opts) when From > To -> [];
canonical(Pusd, From, To, Opts) ->
    case lib_arweave_scheduler_blocks:read_assignment(Pusd, From, Opts) of
        {ok, A} -> [{canonical_arweave, A} | canonical(Pusd, From + 1, To, Opts)];
        _ -> []
    end.

%% `A' as the next slot: what PUSD's scheduler vouches for, carrying what the
%% message's signer vouches for, and the ID the chain continues with.
step({canonical_arweave, A}, R = #{scheduler_device := <<"arweave-scheduler@1.0">>}) ->
    step(A, R, canonical_arweave);
step(_A, #{scheduler_device := <<"arweave-scheduler@1.0">>}) ->
    {refused, <<"Arweave assignments must come from local canonical synchronization">>};
step(A, R) -> step(A, R, signed_scheduler).

step(A, R = #{ pusd := Pusd, slot := Slot, chain := Chain, schedulers := Schedulers,
        scheduler_device := SchedulerDevice, http := HTTPOpts, opts := ReplicaOpts }, Origin) ->
    Opts = case Origin of
        canonical_arweave -> index_read_opts(ReplicaOpts);
        signed_scheduler -> maps:without(?NODE_KEY_OPTS, HTTPOpts)
    end,
    try
        {Vouch, Kept} =
            case SchedulerDevice of
                <<"arweave-scheduler@1.0">> ->
                    {ok, need(arweave_assignment(A, Pusd, Slot + 1, Opts),
                        <<"invalid Arweave assignment provenance">>)};
                _ ->
                    case vouched(A, Schedulers, Opts) of
                        false -> {held, unsigned_assignment(A, Opts)};
                        Signed -> {ok, Signed}
                    end
            end,
        Get = fun(K) -> hb_maps:get(K, Kept, not_found, Opts) end,
        need(hb_util:int(Get(<<"slot">>)) =:= Slot + 1, <<"slot out of order">>),
        need(hb_util:human_id(Get(<<"process">>)) =:= Pusd, <<"assignment for another process">>),
        need(
            SchedulerDevice =:= <<"arweave-scheduler@1.0">>
                orelse Get(<<"base-hashpath">>) =:= Chain,
            <<"assignment breaks the hash chain">>
        ),
        RawBody = case Origin of
            canonical_arweave -> hb_cache:read_all_commitments(
                hb_cache:ensure_loaded(Get(<<"body">>), Opts), Opts);
            signed_scheduler -> hb_cache:ensure_all_loaded(Get(<<"body">>), Opts)
        end,
        Body = need(served_body(RawBody, Origin, R, Opts),
            <<"message signature does not verify">>),
        % The vouched assignment says whose slot this is; a message that names
        % a process at all must name PUSD.
        need(message_for_process(Body, Pusd, Slot + 1, Opts),
            <<"message is for another process">>),
        AssignmentID =
            case SchedulerDevice of
                <<"arweave-scheduler@1.0">> -> none;
                _ -> hb_message:id(Kept, all, Opts)
            end,
        {Vouch, Kept#{ <<"body">> => Body }, AssignmentID}
    catch
        throw:{refused, Why} -> {refused, Why};
        Class:Reason:Stacktrace ->
            ?event(bridge, {replica_malformed_assignment,
                {class, Class}, {reason, Reason}, {trace, Stacktrace}}),
            % The public status serves this: a fixed reason, never the call's
            % arguments (node options, keys, RPC URLs). The detail is logged.
            {refused, <<"malformed assignment: ", (atom_to_binary(Class))/binary>>}
    end.

%% An assignment the scheduler did not sign, as its fields alone: its ID is
%% recomputed here, never read off a commitment, so only the chain a later
%% signed slot commits to can make it count (`advance_each/3'). One signed by
%% a key the scheduler does not hold is not one of these: it is refused.
unsigned_assignment(A, Opts) when is_map(A) ->
    Comms = hb_maps:get(<<"commitments">>, A, #{}, Opts),
    need(not (is_map(Comms) andalso lists:any(fun(C) -> real(C, any) end, maps:values(Comms))),
        <<"assignment not signed by the scheduler">>),
    hb_message:uncommitted(A);
unsigned_assignment(_, _) -> throw({refused, <<"assignment not signed by the scheduler">>}).

arweave_assignment(A, Pusd, Slot, Opts) when is_map(A) ->
    Get = fun(K) -> hb_maps:get(K, A, not_found, Opts) end,
    Hash = Get(<<"block-hash">>),
    try
        Valid = hb_util:int(Get(<<"slot">>)) =:= Slot
            andalso hb_util:human_id(Get(<<"process">>)) =:= Pusd
            andalso Get(<<"type">>) =:= <<"Assignment">>
            andalso hb_util:int(Get(<<"block-height">>)) >= 0
            andalso hb_util:int(Get(<<"block-index">>)) >= 0
            andalso hb_util:int(Get(<<"timestamp">>)) >= 0
            andalso is_binary(Hash) andalso byte_size(Hash) =:= 64
            andalso validated_block(hb_util:int(Get(<<"block-height">>)), Hash, Opts),
        case Valid of true -> A; false -> false end
    catch _:_ -> false
    end;
arweave_assignment(_, _, _, _) -> false.

%% The block an Arweave assignment names is the block this node's own sync
%% verified at that height (dev_arweave_scheduler_sync: recomputed
%% indep_hash and tx_root, confirmed by its descendants).
validated_block(Height, Hash, Opts) ->
    case lib_arweave_scheduler_blocks:read_block(Height, Opts) of
        {ok, Block} ->
            hb_util:encode(hb_util:decode(
                hb_maps:get(<<"indep-hash">>, Block, <<>>, Opts))) =:= Hash;
        _ -> false
    end.

%% Any signature type HB verifies vouches for a body (an ECDSA L1 tx is one);
%% a body with none is unsigned input; only a signature that fails to verify
%% stops the replica.
body_is_what_pusd_receives_test() ->
    W = ar_wallet:new_ecdsa(),
    TX = ar_tx:sign(#tx{ format = 2, target = crypto:strong_rand_bytes(32),
        tags = [{<<"Action">>, <<"Transfer">>}] }, W),
    Ecdsa = hb_message:convert(TX, <<"structured@1.0">>, <<"tx@1.0">>, #{}),
    ?assert(hb_message:verify(Ecdsa, all, #{})),
    ?assertMatch(#{ <<"action">> := <<"Transfer">> }, body(Ecdsa, #{})),
    Unsigned = #{ <<"action">> => <<"Transfer">>, <<"quantity">> => <<"1">> },
    ?assertEqual(Unsigned, body(Unsigned, #{})),
    Rsa = hb_message:commit(Unsigned, #{ <<"priv-wallet">> => ar_wallet:new() }),
    ?assertMatch(#{ <<"quantity">> := <<"1">> }, body(Rsa, #{})),
    ?assertEqual(false, body(Rsa#{ <<"quantity">> => <<"2">> }, #{})).

%% The replica computes in its own store but reads the node's verified
%% Arweave index, which survives a new build; without one it keeps its own.
replica_reads_the_nodes_arweave_index_test() ->
    Replica = #{ <<"store-module">> => hb_store_volatile, <<"name">> => <<"replica">> },
    Index = #{ <<"store-module">> => hb_store_volatile, <<"name">> => <<"index">> },
    Computed = #{ <<"store-module">> => hb_store_volatile, <<"name">> => <<"replica.computed">> },
    Shared = execution_opts(#{ <<"arweave-scheduler-store">> => [Index] }, Replica, Computed),
    ?assertEqual([Index], maps:get(<<"arweave-scheduler-store">>, Shared)),
    ?assertEqual([Computed, Replica], maps:get(<<"store">>, Shared)),
    ?assertEqual([Replica], maps:get(<<"scheduler-store">>, Shared)),
    ?assertEqual([Computed], maps:get(<<"process-store">>, Shared)),
    ?assertEqual([Index], maps:get(<<"arweave-scheduler-store">>,
        execution_opts(#{ arweave_scheduler_store => Index }, Replica, Computed))),
    % A default the node did not name is never shared.
    ?assertEqual([Replica], maps:get(<<"arweave-scheduler-store">>,
        execution_opts(#{ <<"store">> => [Index] }, Replica, Computed))).

%% What a replica computes is never the node's to deliver: its options say
%% so, and `lib_process_cache:delivery_store/1' then gives none, so the
%% node's deliverer is never started on, or notified from, the replica's
%% store (2026-11-18: one squatted the L1 ledger's name for 12 hours;
%% `dev_push:replica_never_starts_the_deliverer_test_').
replica_does_not_deliver_test() ->
    Verified = #{ <<"store-module">> => hb_store_lmdb, <<"name">> => <<"replica">> },
    Computed = #{ <<"store-module">> => hb_store_lmdb, <<"name">> => <<"replica.computed">> },
    ?assertEqual(false, maps:get(<<"process-delivery">>,
        execution_opts(#{ <<"process-delivery">> => true }, Verified, Computed))).

%% A signed ANS-104 body whose `original-tags' arrive as links (as a node
%% serves a stored item) does not verify; the raw item, fetched by its signed
%% ID, does. A raw item under another ID, or none, is not believed.
served_ans104_body_is_refetched_raw_test_() ->
    {timeout, 60, fun served_ans104_body_is_refetched_raw/0}.

served_ans104_body_is_refetched_raw() ->
    hb:init(),
    Store = hb_test_utils:test_store(),
    NodeOpts = #{ <<"store">> => [Store], <<"priv-wallet">> => ar_wallet:new() },
    Node = hb_http_server:start_node(NodeOpts),
    Signed = hb_message:commit(#{ <<"type">> => <<"Process">>, <<"name">> => <<"lane">>,
        <<"device">> => <<"process@1.0">>, <<"variant">> => <<"ao.N.1">> },
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"ans104@1.0">>),
    % As a node holds it: parsed from the raw item, with its `original-tags'.
    Item = hb_message:convert(
        hb_message:convert(Signed, <<"ans104@1.0">>, <<"structured@1.0">>, #{}),
        <<"structured@1.0">>, <<"ans104@1.0">>, #{}),
    {ok, _} = hb_cache:write(Item, NodeOpts),
    [{ID, C}] = maps:to_list(maps:get(<<"commitments">>, Item)),
    Tags = maps:get(<<"original-tags">>, C, [1, 2, 3, 4]),
    Served = Item#{ <<"commitments">> => #{ ID => C#{ <<"original-tags">> =>
        [<<"ao:", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>> || _ <- Tags] } } },
    Opts = #{},
    ?assertEqual(false, body(Served, Opts)),
    R = #{ url => hb_util:bin(Node) },
    Body = served_body(Served, signed_scheduler, R, Opts),
    ?assertNotEqual(false, Body),
    ?assertEqual(ID, hb_message:id(Body, signed, Opts)),
    ?assertEqual(<<"lane">>, hb_maps:get(<<"name">>, Body, Opts)),
    % Canonical Arweave input is never fetched from a peer.
    ?assertEqual(false, served_body(Served, canonical_arweave, R, Opts)),
    % An ID the scheduler does not hold is not believed.
    Other = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertEqual(false, served_body(Served#{ <<"commitments">> => #{ Other => C } },
        signed_scheduler, R, Opts)),
    % An item that verifies as served is never refetched.
    ?assertEqual(ID, hb_message:id(served_body(Item, signed_scheduler,
        #{ url => <<"http://127.0.0.1:1">> }, Opts), signed, Opts)).

arweave_assignment_names_a_validated_block_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"replica-validated">>),
    ok = hb_store:start(Store),
    Opts = #{ <<"store">> => [Store] },
    Pusd = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Hash = hb_util:encode(crypto:strong_rand_bytes(48)),
    A = #{<<"process">> => Pusd, <<"slot">> => 1,
        <<"type">> => <<"Assignment">>, <<"block-height">> => 100,
        <<"block-index">> => 0, <<"timestamp">> => 1700000000,
        <<"block-hash">> => Hash},
    try
        % No block this node verified at that height.
        ?assertEqual(false, arweave_assignment(A, Pusd, 1, Opts)),
        {ok, _} = lib_arweave_scheduler_blocks:write_block(100,
            #{ <<"height">> => 100, <<"indep-hash">> => Hash }, Opts),
        ?assertEqual(A, arweave_assignment(A, Pusd, 1, Opts)),
        % A block hash this node did not verify at that height.
        ?assertEqual(false, arweave_assignment(
            A#{ <<"block-hash">> => hb_util:encode(crypto:strong_rand_bytes(48)) },
            Pusd, 1, Opts))
    after
        hb_store:stop(Store)
    end.

peer_arweave_metadata_is_not_authority_test() ->
    Pusd = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Claimed = #{<<"process">> => Pusd, <<"slot">> => 1,
        <<"type">> => <<"Assignment">>, <<"block-height">> => 100,
        <<"block-index">> => 0, <<"timestamp">> => 1700000000,
        <<"block-hash">> => hb_util:encode(crypto:strong_rand_bytes(48))},
    ?assertMatch({refused, _}, step(Claimed,
        #{scheduler_device => <<"arweave-scheduler@1.0">>})).

%% A replica stored by another build is dropped by `load/4' (the attestor's)
%% and kept by `load/5' with `keep' (the follower's): a store from before the
%% two stores stays readable, and so does what another build computed. What
%% was verified survives the attestor's drop of what was computed. Both
%% snapshot the slot each call computes.
other_build_kept_only_when_asked_test_() ->
    {timeout, 60, fun other_build_kept_only_when_asked/0}.
other_build_kept_only_when_asked() ->
    hb:init(),
    Dir = <<"/tmp/replica-build-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    Pusd = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Base = <<Dir/binary, "/", Pusd/binary>>,
    Store = #{ <<"store-module">> => hb_store_lmdb, <<"name">> => Base },
    Unreachable = <<"http://127.0.0.1:1">>,
    Seed =
        fun() ->
            ok = filelib:ensure_dir(binary_to_list(<<Base/binary, "/">>)),
            ok = hb_store:start([Store]),
            ok = hb_store:write([Store], #{ <<"marker">> => <<"kept">> }, #{}),
            ok = hb_store:flush([Store], #{}),
            ok = file:write_file(<<Base/binary, ".cursor.json">>,
                hb_json:encode(#{ <<"slot">> => 3, <<"build">> => <<"another@0">> }))
        end,
    Marker = fun() -> hb_store:read([Store], #{ <<"read">> => <<"marker">>, <<"exact">> => true }, #{}) end,
    Seed(),
    #{ opts := ROpts } = load(Pusd, Unreachable, #{}, Dir, keep),
    ?assertEqual({ok, <<"kept">>}, Marker()),
    ?assertEqual(true, maps:get(<<"process-snapshot-target">>, ROpts)),
    _ = load(Pusd, Unreachable, #{}, Dir),
    ?assertNotEqual({ok, <<"kept">>}, Marker()),
    % This layout, another build: `keep' leaves the computed store alone,
    % `drop' resets it and only it.
    Computed = #{ <<"store-module">> => hb_store_lmdb, <<"name">> => <<Base/binary, ".computed">> },
    Mark =
        fun(S, V) ->
            ok = hb_store:write([S], #{ <<"marker">> => V }, #{}),
            ok = hb_store:flush([S], #{})
        end,
    Read = fun(S) -> hb_store:read([S], #{ <<"read">> => <<"marker">>, <<"exact">> => true }, #{}) end,
    Mark(Store, <<"verified">>),
    Mark(Computed, <<"computed">>),
    Layout2 = fun() ->
        ok = file:write_file(<<Base/binary, ".cursor.json">>,
            hb_json:encode(#{ <<"layout">> => ?LAYOUT, <<"slot">> => 3,
                <<"computed">> => 3, <<"build">> => <<"another@0">> }))
    end,
    Layout2(),
    _ = load(Pusd, Unreachable, #{}, Dir, keep),
    ?assertEqual({ok, <<"computed">>}, Read(Computed)),
    Layout2(),
    _ = load(Pusd, Unreachable, #{}, Dir),
    ?assertNotEqual({ok, <<"computed">>}, Read(Computed)),
    ?assertEqual({ok, <<"verified">>}, Read(Store)),
    % Another build, the same code computing PUSD: `drop' keeps it all. Code
    % that computes PUSD otherwise, whatever build: the computed store goes.
    Keyed = fun(Key) ->
        ok = file:write_file(<<Base/binary, ".cursor.json">>,
            hb_json:encode(#{ <<"layout">> => ?LAYOUT, <<"slot">> => 3, <<"computed">> => 3,
                <<"build">> => <<"another@0">>, <<"compute">> => Key }))
    end,
    Mark(Computed, <<"computed">>),
    Keyed(compute_key(#{})),
    _ = load(Pusd, Unreachable, #{}, Dir),
    ?assertEqual({ok, <<"computed">>}, Read(Computed)),
    Keyed(hb_util:encode(crypto:strong_rand_bytes(32))),
    _ = load(Pusd, Unreachable, #{}, Dir),
    ?assertNotEqual({ok, <<"computed">>}, Read(Computed)),
    ?assertEqual({ok, <<"verified">>}, Read(Store)).

%% The compute key is the code of `?COMPUTE_MODULES', every one of them
%% loaded here, and a packaged module's is read from its archive without the
%% package's hash: its `module_info(md5)' changes with any file of the
%% package, and `process@1.0' carries the gas libraries.
compute_key_is_the_code_test() ->
    hb:init(),
    Modules = compute_modules(#{}),
    ?assertEqual([], [ M || {_, M} <- Modules, not is_atom(M) orelse not erlang:module_loaded(M) ]),
    Key = compute_key(#{}),
    ?assertEqual(Key, compute_key(#{})),
    % The archive's BEAM is the one loaded, and its code is what the key
    % holds, not the package-named `module_info(md5)'.
    {_, Process} = lists:keyfind({<<"process@1.0">>, root}, 1, Modules),
    {ok, Beam} = archived_beam(Process, #{}),
    ?assertEqual({ok, {Process, Process:module_info(md5)}}, beam_lib:md5(Beam)),
    ?assertNotEqual(Process:module_info(md5), code(Process, #{})).

%% One source under two package hashes is one code, though its name, its
%% package's names, its literals and its funs all carry the hash; another
%% source is another code.
package_hash_is_not_the_code_test() ->
    Compile = fun(Hash, Body) ->
        Mod = <<"_hb_device_t_1_0_", Hash/binary>>,
        Src = <<"-module('", Mod/binary, "').\n-export([f/0]).\n"
            "f() -> {[{'", Mod/binary, "', '", Mod/binary, "__lib'}], fun() -> ",
            Body/binary, " end, '", Mod/binary, "__lib':g()}.\n">>,
        {ok, Tokens, _} = erl_scan:string(binary_to_list(Src)),
        Forms = [ F || Form <- split_forms(Tokens, []), {ok, F} <- [erl_parse:parse_form(Form)] ],
        {ok, _, Beam} = compile:forms(Forms, [binary]),
        Beam
    end,
    A = binary:copy(<<"a">>, 52),
    B = binary:copy(<<"b">>, 52),
    One = Compile(A, <<"1">>),
    ?assertNotEqual(beam_lib:md5(One), beam_lib:md5(Compile(B, <<"1">>))),
    ?assertEqual(beam_code(One, A), beam_code(Compile(B, <<"1">>), B)),
    ?assertNotEqual(beam_code(One, A), beam_code(Compile(B, <<"2">>), B)).

split_forms([], []) -> [];
split_forms([Dot = {dot, _} | Rest], Form) -> [lists:reverse([Dot | Form]) | split_forms(Rest, [])];
split_forms([Token | Rest], Form) -> split_forms(Rest, [Token | Form]).

%% A slot that crashes a check is refused with the same scrubbed text as a
%% failed pass: the public status never shows a call's arguments.
replica_failure_is_scrubbed_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"replica-scrubbed">>),
    ok = hb_store:start(Store),
    Pusd = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Secret = <<"https://rpc.example/v2/KEY">>,
    Opts = #{<<"store">> => [Store], <<"rpc">> => Secret},
    Hash = hb_util:encode(crypto:strong_rand_bytes(48)),
    {ok, _} = lib_arweave_scheduler_blocks:write_block(100,
        #{<<"height">> => 100, <<"indep-hash">> => Hash}, Opts),
    % A verified block, and an assignment with no message to load.
    A = #{<<"process">> => Pusd, <<"slot">> => 1,
        <<"type">> => <<"Assignment">>, <<"block-height">> => 100,
        <<"block-index">> => 0, <<"timestamp">> => 1700000000,
        <<"block-hash">> => Hash},
    {refused, Why} = step({canonical_arweave, A}, #{pusd => Pusd, slot => 0,
        chain => none, schedulers => [], http => #{},
        scheduler_device => <<"arweave-scheduler@1.0">>,
        opts => Opts}),
    hb_store:stop(Store),
    ?assertMatch(<<"malformed assignment: ", _/binary>>, Why),
    ?assertEqual(nomatch, binary:match(Why, <<"KEY">>)).

%% The computed store keeps only what the replica acts on and resumes from:
%% the newest two snapshots and the newest two states. Every other state goes,
%% and nothing of the verified store is touched.
%% @doc Catch-up runs at low priority and gives the caller its own back, also
%% when it fails.
low_priority_catch_up_test() ->
    normal = element(2, process_info(self(), priority)),
    ?assertEqual(low, at_low_priority(fun() -> element(2, process_info(self(), priority)) end)),
    ?assertEqual(normal, element(2, process_info(self(), priority))),
    ?assertError(boom, at_low_priority(fun() -> erlang:error(boom) end)),
    ?assertEqual(normal, element(2, process_info(self(), priority))).

prune_keeps_the_head_test() ->
    Verified = hb_test_utils:test_store(hb_store_lmdb, <<"replica-prune">>),
    Computed = hb_test_utils:test_store(hb_store_lmdb, <<"replica-prune.computed">>),
    ok = hb_store:start([Verified, Computed]),
    Pusd = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Key = fun(K, S) -> iolist_to_binary(io_lib:format("pstate/~s/~s/~12..0B", [Pusd, K, S])) end,
    Rows = maps:from_list(
        [ {Key(<<"f">>, S), <<"state">>} || S <- lists:seq(0, 120) ] ++
        [ {Key(<<"s">>, S), term_to_binary({1, #{ <<"timestamp">> => erlang:system_time(millisecond) }})}
        || S <- lists:seq(0, 120, 25) ]),
    ok = hb_store:write([Computed], Rows, #{}),
    ok = hb_store:write([Verified], #{ <<"assignment">> => <<"kept">> }, #{}),
    ok = prune(#{ pusd => Pusd, opts => execution_opts(#{}, Verified, Computed) }),
    Left = fun(K) ->
        {ok, L} = hb_store:list([Computed], <<"pstate/", Pusd/binary, "/", K/binary>>, #{}),
        lists:sort([ binary_to_integer(N) || N <- L ])
    end,
    ?assertEqual([75, 100], Left(<<"s">>)),
    ?assertEqual([75, 100, 119, 120], Left(<<"f">>)),
    ?assertEqual({ok, <<"kept">>}, hb_store:read([Verified], <<"assignment">>, #{})).

%% The replica reads PUSD's schedule from this node's own Arweave index, the
%% one its `~arweave-scheduler@1.0' materialized, and never from a gateway:
%% the node here has none it could reach.
canonical_schedule_is_read_locally_test() ->
    #{ r := R, put := Put, pusd := Pusd, opts := ROpts } = index_fixture(<<"local">>, 2),
    Put(<<"~arweave-scheduler@1.0/assignments/", Pusd/binary, "/1">>,
        #{<<"process">> => Pusd, <<"slot">> => 1, <<"type">> => <<"Assignment">>,
            <<"body">> => #{<<"source">> => <<"local-index">>}}),
    {2, [{canonical_arweave, Read}]} = fetch(R, 1, 25),
    RO = index_read_opts(ROpts),
    Body = hb_cache:ensure_loaded(hb_maps:get(<<"body">>, Read, RO), RO),
    ?assertEqual(<<"local-index">>, hb_maps:get(<<"source">>, Body, RO)),
    % One read, never past what was asked for.
    ?assertMatch({2, []}, fetch(R, 2, 25)),
    ?assertMatch({2, [_]}, fetch(R, 1, 1)).

%% An empty read is not the head. The node holds slots 0..2 of PUSD; the
%% replica, at slot 1, can read none past it: it is behind, and says so,
%% until its slot is the head. Before, an empty read was "caught up"
%% (`stopped' null), and every attestor endorsed against a root view hours
%% old (2026-11-16: slot 7 of 207 for twenty minutes).
empty_read_is_not_the_head_test() ->
    #{ r := R, put := Put, pusd := Pusd } = index_fixture(<<"head">>, 2),
    {R1, 25} = advance(R#{ slot := 1, computed := 1 }, 25),
    ?assertEqual(<<"catching up to the canonical Arweave schedule: slot 1 of 2">>,
        maps:get(stopped, R1)),
    ?assertEqual(2, maps:get(head, R1)),
    % At the head, and only there, nothing stops it.
    Put(<<"~arweave-scheduler@1.0/sync/process/", Pusd/binary>>, #{<<"next-slot">> => 2}),
    {R2, 25} = advance(R#{ slot := 1, computed := 1 }, 25),
    ?assertMatch(#{ head := 1, stopped := null }, R2),
    % A schedule this node has not materialized, or an index confirming too
    % little, is no head at all.
    ?assertMatch({R3, 25} when is_binary(map_get(stopped, R3)),
        advance(R#{ pusd := hb_util:human_id(crypto:strong_rand_bytes(32)) }, 25)),
    ?assertMatch({error, _},
        fetch(R#{ http := #{ <<"arweave-scheduler-confirmation-depth">> => 1 } }, 1, 25)).

%% Slots the scheduler did not sign are held, and accepted with the first
%% later slot it did sign whose chain runs through them (public's YAP and WIN,
%% 2026-11-29). A held slot whose fields were changed breaks that chain, and
%% the replica stops there; a slot another key signed is refused outright.
unsigned_slots_count_through_the_chain_test_() ->
    {timeout, 60, fun() ->
        hb:init(),
        Name = integer_to_binary(erlang:unique_integer([positive])),
        Verified = hb_test_utils:test_store(hb_store_volatile, <<"held-", Name/binary>>),
        Computed = hb_test_utils:test_store(hb_store_volatile, <<"held-c-", Name/binary>>),
        ok = hb_store:start([Verified, Computed]),
        {ok, URL, Mock} = hb_mock_server:start([{"/[...]", schedule, {504, <<"slow">>}}]),
        Cursor = <<"cache-test-held-", Name/binary, ".cursor.json">>,
        Sched = ar_wallet:new(),
        Pusd = hb_util:human_id(crypto:strong_rand_bytes(32)),
        R0 = #{ pusd => Pusd, url => URL, http => #{}, verified => Verified,
            opts => execution_opts(#{}, Verified, Computed), cursor => Cursor,
            compute => <<"test">>, proc => #{ <<"type">> => <<"Process">> },
            schedulers => [hb_committer:uri(hb_util:human_id(ar_wallet:to_address(Sched)))],
            scheduler_device => <<"scheduler@1.0">>, slot => 0, chain => Pusd,
            last => none, computed => 0, head => undefined, stopped => null },
        Make = fun(Slot, Base, Signer, N) ->
            A = #{ <<"type">> => <<"Assignment">>, <<"process">> => Pusd,
                <<"slot">> => Slot, <<"base-hashpath">> => Base,
                <<"body">> => #{ <<"target">> => Pusd, <<"n">> => N } },
            case Signer of
                none -> A;
                W -> hb_message:commit(A, #{ <<"priv-wallet">> => W })
            end
        end,
        Next = fun(Base, A) -> next_chain(R0, Base, hb_message:id(A, all, #{})) end,
        A1 = Make(1, Pusd, Sched, 1),
        A2 = Make(2, Next(Pusd, A1), none, 2),
        A3 = Make(3, Next(Next(Pusd, A1), A2), none, 3),
        C3 = Next(Next(Next(Pusd, A1), A2), A3),
        A4 = Make(4, C3, Sched, 4),
        try
            % No signed slot after 2 and 3 yet: held, and not the head.
            {R1, _} = advance_each([A1, A2, A3], R0, 100),
            ?assertEqual(1, maps:get(slot, R1)),
            ?assertEqual(2, length(held(R1))),
            ?assertEqual(<<"waiting for the scheduler's signature over slot 2">>,
                waiting_on_signature(R1)),
            % Slot 4's signature covers them: all three accepted.
            {R2, _} = advance_each([A1, A2, A3, A4], R0, 100),
            ?assertEqual(4, maps:get(slot, R2)),
            ?assertEqual([], held(R2)),
            ?assertEqual(Next(C3, A4), maps:get(chain, R2)),
            % Slot 3 as some other node serves it: slot 4 no longer continues it.
            {R3, _} = advance_each([A1, A2, Make(3, Next(Next(Pusd, A1), A2), none, 33), A4],
                R0, 100),
            ?assertEqual(1, maps:get(slot, R3)),
            ?assertEqual(<<"assignment breaks the hash chain at slot 4">>, maps:get(stopped, R3)),
            % Signed, but not by the scheduler: refused, never held.
            {R4, _} = advance_each([A1, Make(2, Next(Pusd, A1), ar_wallet:new(), 2)], R0, 100),
            ?assertEqual(1, maps:get(slot, R4)),
            ?assertEqual(<<"assignment not signed by the scheduler at slot 2">>,
                maps:get(stopped, R4))
        after
            hb_mock_server:stop(Mock),
            file:delete(Cursor)
        end
    end}.

%% A peer schedule is asked for in pages a busy node can build: a 5,000-slot
%% page (~14 MB) took longer than the 300 s a request may wait, and every
%% retry asked for the same page (CAPACITY_LOG_1118, breakpoint 19). A page
%% that fails says why, instead of a bare "unavailable".
replica_pages_are_bounded_and_say_why_test_() ->
    {timeout, 60, fun() ->
        {ok, URL, Mock} = hb_mock_server:start([{"/[...]", schedule, {504, <<"slow">>}}]),
        Pusd = hb_util:human_id(crypto:strong_rand_bytes(32)),
        R = #{ pusd => Pusd, url => URL, http => #{}, slot => 0, head => 0, stopped => null },
        {R1, _} = advance(R, ?MAX_SLOTS),
        [Req | _] = hb_mock_server:get_requests(Mock, schedule),
        Query = maps:from_list(uri_string:dissect_query(maps:get(<<"qs">>, Req))),
        Asked = binary_to_integer(maps:get(<<"to">>, Query))
            - binary_to_integer(maps:get(<<"from">>, Query)) + 1,
        ?assert(Asked =< 500),
        Stopped = maps:get(stopped, R1),
        ?assertNotEqual(<<"PUSD's schedule is unavailable">>, Stopped),
        ?assertNotEqual(nomatch, binary:match(Stopped, <<"504">>)),
        hb_mock_server:stop(Mock)
    end}.

%% A node's Arweave index (blocks to 18, PUSD materialized to `Head'), in a
%% store of its own, and a replica reading it.
index_fixture(Name, Head) ->
    hb:init(),
    Index = hb_test_utils:test_store(hb_store_volatile, <<"index-", Name/binary>>),
    Verified = hb_test_utils:test_store(hb_store_volatile, <<"verified-", Name/binary>>),
    Computed = hb_test_utils:test_store(hb_store_volatile, <<"computed-", Name/binary>>),
    ok = hb_store:start([Index, Verified, Computed]),
    NodeOpts = #{ <<"store">> => [Index], <<"arweave-scheduler-store">> => [Index],
        <<"gateway">> => <<"http://127.0.0.1:1">> },
    ROpts = execution_opts(NodeOpts, Verified, Computed),
    Pusd = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Put = fun(Path, Value) ->
        {ok, ID} = hb_cache:write(Value, NodeOpts),
        ok = hb_cache:link(ID, Path, NodeOpts)
    end,
    Put(<<"~arweave-scheduler@1.0/sync/process/", Pusd/binary>>,
        #{<<"process">> => Pusd, <<"spawn-ordinate">> => <<"10-0">>,
            <<"synced-to">> => 18, <<"next-slot">> => Head + 1}),
    R = #{ pusd => Pusd, scheduler_device => <<"arweave-scheduler@1.0">>, opts => ROpts,
        http => NodeOpts, url => <<"http://127.0.0.1:1">>, slot => 0, computed => 0,
        head => undefined, stopped => null },
    #{ r => R, put => Put, pusd => Pusd, opts => ROpts }.

message_for_process(Body, Pusd, Slot, Opts) ->
    Target = hb_maps:get(<<"target">>, Body, none, Opts),
    AssignTo = hb_maps:get(<<"assign-to">>, Body, none, Opts),
    case {Target, AssignTo, Slot} of
        {T, _, _} when T =/= none ->
            (catch hb_util:human_id(T)) =:= Pusd;
        {none, A, _} when is_binary(A) ->
            lists:member(Pusd, binary:split(A, <<",">>, [global, trim_all]));
        {none, none, 0} ->
            hb_maps:get(<<"type">>, Body, none, Opts) =:= <<"Process">>
                andalso (catch hb_message:id(Body, all, Opts)) =:= Pusd;
        {none, none, _} -> true;
        _ -> false
    end.

need(false, Why) -> throw({refused, Why});
need(true, _) -> true;
need(Value, _) -> Value.

accept(Kept, Id, R = #{ pusd := Pusd, slot := Slot, chain := Chain, proc := Proc, opts := ROpts,
        scheduler_device := SchedulerDevice, http := Opts, verified := Verified }) ->
    % Kept where the scheduler cache keeps a slot, so PUSD computes from it:
    % with what was verified, which no code change touches.
    VOpts = ROpts#{ <<"store">> => [Verified] },
    % One row with its message, as the scheduler keeps it (`hb_cache').
    {ok, _} = hb_cache:write(Kept, VOpts#{ <<"cache-pack">> => true }),
    Stored = hb_message:id(Kept, signed, VOpts),
    ok = hb_cache:link(Stored, slot_path(Pusd, Slot + 1, SchedulerDevice), VOpts),
    ok = hb_store:flush([Verified], VOpts),
    NextChain =
        case SchedulerDevice of
            <<"arweave-scheduler@1.0">> -> Chain;
            _ -> next_chain(R, Chain, Id)
        end,
    Next = R#{ slot := Slot + 1, last := Stored, chain := NextChain },
    ok = write_cursor(Next),
    Next.

next_chain(#{ proc := Proc, http := Opts }, Chain, Id) ->
    hb_path:hashpath(Chain, Id, hb_path:hashpath_alg(Proc, Opts), Opts).

write_cursor(#{ cursor := File, slot := Slot, chain := Chain, last := Last,
        compute := Key, computed := Computed }) ->
    write_durably(File, hb_json:encode(#{ <<"layout">> => ?LAYOUT, <<"slot">> => Slot,
        <<"chain">> => Chain, <<"last">> => Last, <<"compute">> => Key,
        <<"computed">> => Computed })).

%% The cursor reaches the disk before it replaces the old one.
write_durably(File, Bin) ->
    Tmp = <<File/binary, ".tmp">>,
    {ok, Fd} = file:open(Tmp, [write, raw, binary]),
    ok = file:write(Fd, Bin),
    ok = file:sync(Fd),
    ok = file:close(Fd),
    file:rename(Tmp, File).

%% Where the scheduler cache keeps a slot (dev_scheduler_cache's layout; that
%% module is another package, so it is not called).
slot_path(Pusd, Slot, _) ->
    hb_path:to_binary([<<"~scheduler@1.0">>, <<"assignments">>, Pusd, integer_to_binary(Slot)]).

%% The schedulers PUSD names, as committer URIs.
schedulers(Proc, Opts) ->
    List = case hb_ao:get_first([{Proc, <<"scheduler">>}, {Proc, <<"scheduler-location">>}], [], Opts) of
        L when is_list(L) -> L;
        B when is_binary(B) -> binary:split(B, <<",">>, [global, trim_all]);
        _ -> []
    end,
    [hb_committer:uri(string:trim(S)) || S <- List].

-ifdef(TEST).
%% @doc For `dev_bridge_attestor:compute_path_is_listed_test_': the modules of
%% HyperBEAM and the Lua VM that run while a replica computes `Slots' in turn
%% from nothing (`Drop()' gives it with its computed store dropped), in its
%% process and any it spawns. Every function of every module is call-counted
%% for the window, those loaded meanwhile too (`on_load'), and only calls by
%% those processes count: a module another test's server loaded meanwhile is
%% not the computation's (under eunit-all it was: an Arweave scheduler's
%% sync, an HTTP server, the offsite journal).
%%
%% The process computes once untraced first, as an attestor's long-lived loop
%% has, so the servers and memos a first computation starts are not counted
%% as the computation's (a scheduler server's uploader ticks, metrics). The
%% replica runs no worker (`execution_opts/3'): traced in every process
%% instead, the same computation ran no other module of these, only whatever
%% else the node was doing.
compute_path(Drop, Slots) ->
    Caller = self(),
    Worker = spawn(fun() ->
        Warm = Drop(),
        [ {ok, _} = compute(Warm, Slot) || Slot <- Slots ],
        R = Drop(),
        Caller ! {self(), ready},
        receive go -> Caller ! {self(), catch [ {ok, _} = compute(R, Slot) || Slot <- Slots ]} end,
        receive stop -> ok end
    end),
    receive {Worker, ready} -> ok end,
    erlang:trace_pattern({'_', '_', '_'}, true, [call_count]),
    erlang:trace_pattern(on_load, true, [call_count]),
    erlang:trace(Worker, true, [call, set_on_spawn]),
    Worker ! go,
    receive {Worker, Done} -> ok end,
    erlang:trace(Worker, false, [call, set_on_spawn]),
    Worker ! stop,
    [_ | _] = Done,
    Run = [ M || {M, _} <- code:all_loaded(), ours(M), called(M) =/= [] ],
    erlang:trace_pattern(on_load, false, [call_count]),
    erlang:trace_pattern({'_', '_', '_'}, false, [call_count]),
    lists:usort(Run).

%% `?OFF_COMPUTE_MODULES' as `compute_modules/1' gives `?COMPUTE_MODULES'.
off_compute_modules(Opts) -> resolve_modules(?OFF_COMPUTE_MODULES, Opts).

%% The functions of `M' that ran, but `module_info': reading a module's
%% attributes or exports runs none of its code.
called(M) ->
    [ {F, A, N} || {F, A} <- M:module_info(functions), F =/= module_info,
        {call_count, N} <- [erlang:trace_info({M, F, A}, call_count)],
        is_integer(N), N > 0 ].

%% HyperBEAM's (AO-Core, or a packaged device) or the Lua VM's.
ours(M) ->
    hb_device_name:is_generated(M)
        orelse lists:prefix("luerl", atom_to_list(M))
        orelse application:get_application(M) =:= {ok, hb}.
-endif.

-ifdef(TEST).
%% @doc A replica computes what its process's scheduler computes, whatever
%% this node's own fuel floor or retired list: two nodes that differ only in
%% those get the same execution options, and a wasm-patch budget in them is the
%% process's own.
replica_ignores_node_policy_test() ->
    V = #{ <<"store-module">> => hb_store_lmdb, <<"name">> => <<"cache-TEST/replica-policy-v">> },
    C = #{ <<"store-module">> => hb_store_lmdb, <<"name">> => <<"cache-TEST/replica-policy-c">> },
    Base = #{ <<"store">> => [V] },
    Paralith = Base#{ <<"wasm-patch-fuel-per-slot">> => 2000000000000,
        wasm_patch_fuel_init => 1, <<"process-compute-deny">> => [<<"x">>] },
    ?assertEqual(execution_opts(Base, V, C), execution_opts(Paralith, V, C)),
    ROpts = execution_opts(Paralith, V, C),
    ?assertEqual(not_found, hb_opts:get(<<"wasm-patch-fuel-per-slot">>, not_found, ROpts)),
    ?assertEqual([], hb_opts:get(<<"process-compute-deny">>, [], ROpts)).
-endif.
