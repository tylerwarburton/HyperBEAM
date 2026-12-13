%%% @doc `bridge-attestor@1.0': this node as one attestor of the PUSD bridge
%%% (paralith-mono products/bridge/BRIDGE_NATIVE.md). Formerly `bridge@1.0' on
%%% the old fork; what it signs and sends is unchanged.
%%%
%%% A background loop, started by the node's `start' hook, that on every pass:
%%%
%%%   1. computes PUSD (`bridgeinfo', `withdrawals') from assignments it
%%%      verified itself;
%%%   2. scans Base (through `evm-rpc@1.0'), Solana and Sui for deposits and
%%%      releases since its cursors;
%%%   3. authors a `Bridge-Mint' root certificate for each unminted deposit;
%%%   4. signs each pending withdrawal for its chain, and each applied change
%%%      it was a prior member for, and serves those signatures from
%%%      `chain-sig' (they are never stored on the root);
%%%   5. authors a `Bridge-Released' root certificate for each release it saw;
%%%   6. relays root credits, and authors root certificates for fast-ledger
%%%      exits (`Ledger-Exit') and ledger moves (`Ledger-Move-Root').
%%%
%%% A committee action is never a per-member vote: each is ONE inline root
%%% certificate (pusd.lua Root-Execute) this member signs, a strict majority
%%% endorses through `root-endorse', and one data-free carrier lands, at most
%%% one in flight per member at its next root sequence;
%%%   7. votes on each open membership proposal its operator approved
%%%      (`Attestor-Approve' on PUSD), signing the new set for every chain.
%%%
%%% Succession: when PUSD publishes a `successor' (its set voted to move), the
%%% node moves there, but only if the successor names this PUSD as its
%%% `predecessor' and holds the same set at the same epoch. Where it is is kept
%%% in the `follow-file', so a node that missed several moves walks the chain
%%% one hop per pass. The configured `pusd' is where that walk starts; setting
%%% a different one in the config restarts it from there.
%%%
%%% Every message is committed with the node's own wallet, so the node's address
%%% IS its AO attestor identity. Its Base, Solana and Sui keys live in the
%%% `keys-file', made on first start if absent. The node never pays chain gas:
%%% whoever claims a withdrawal submits the collected signatures.
%%%
%%% Proposals and approvals are made on PUSD by the node's operator, from any
%%% AO wallet; the node only ever signs. Endpoints:
%%%   GET  /~bridge-attestor@1.0/keys    this node's four public keys, to join a set
%%%   GET  /~bridge-attestor@1.0/status  cursors, last pass, last error, RPC hosts
%%%   GET  /~bridge-attestor@1.0/nudge   a bridge transaction was just sent: pass
%%%                                      now, then every `fast-interval' for
%%%                                      `fast-window'
%%%   GET  /~bridge-attestor@1.0/chain-sig?withdrawal=ID | ?proposal=ID
%%%                                      this node's chain signature for a
%%%                                      record its last pass verified
%%%   POST /~bridge-attestor@1.0/root-endorse signs an author-signed root
%%%                                      certificate after local verification
%%%
%%% Passes run every `interval' while idle, and every `fast-interval' for
%%% `fast-window' after a pass that found new work (a chain event, or a record
%%% to sign or certify that the pass before did not have). Only work found
%%% keeps the node fast. A nudge only brings the next idle pass forward (still
%%% at least `fast-interval' after the last), so anyone may send one: a nudged
%%% pass that finds nothing new makes nudges wait for the next timed pass, so
%%% a stream of them costs at most one extra pass per `interval'.
%%%
%%% `keys', `status' and `root-endorse' are answered, like `chain-sig', from
%%% rows the loop publishes, never by the loop: `root-endorse' checks a signed
%%% request of bounded size against the loop's last verified snapshot, in the
%%% request's own process (`snapshot/1').
%%%
%%% The cursors and the deposits and releases still waiting are kept in the
%%% `state-file', so a restart picks up where the node left off.
%%%
%%% One rule: the node acts (attests a deposit, signs a release, acknowledges,
%%% votes, follows a successor) only on PUSD state it computed itself from
%%% assignments it verified (`lib_bridge_replica'). It trusts nothing
%%% another node publishes, its own scheduler's included: every attestor,
%%% wherever PUSD runs, reads PUSD the same way. Until a slot verifies there is
%%% nothing to act on; a slot that does not verify is where the replica stays.
%%%
%%% Configuration, under the node option `bridge':
%%%   pusd, scheduler-url (where PUSD's scheduler is reached: transport only,
%%%   nothing it serves is used unverified), replica-dir (default
%%%   `bridge-replica'), interval, fast-interval, fast-window (ms), keys-file,
%%%   state-file, follow-file,
%%%   fast-ledgers => #{ LedgerProcess => #{ node => SchedulerURL } },
%%%   scheduler-device (`scheduler@1.0' or `arweave-scheduler@1.0'),
%%%   arweave-resend-ms (default 30 minutes),
%%%   replica-budget-ms (default 20 s: what one pass spends catching replicas up),
%%%   base => #{ rpc | rpc-file, contract, chain-id, from-block, log-range },
%%%   solana => #{ rpc | rpc-file, program, commitment }, sui => #{ rpc, package, bridge }
%%% `rpc-file' names a file holding the RPC URL. Use it: a URL carries its
%%% provider key, and everything under `bridge' is served by
%%% GET /~meta@1.0/info/bridge.
%%%
%%% Several roots (PUSD, PAR): `bridge => #{ roots => [Root, ...], Shared... }'.
%%% Each root runs its own loop with its own state, replica and follow files.
%%% A root is its own `pusd', `fast-ledgers', `chains', `state-file',
%%% `follow-file' and `replica-dir' over everything else under `bridge'. A
%%% file it does not name is the shared name (or the default) with `-<pusd>'
%%% before its extension, so two roots never share one. A root whose `pusd',
%%% or any of those files, repeats an earlier root's is not started.
%%%
%%% `chains' (default `[base, solana, sui]') is what a root's withdrawals and
%%% deposits run on. Only those of them configured are scanned and signed
%%% for. `arweave' is never scanned, signed or certified by any node: an L1
%%% transfer tagged `Assign-To: <root>' lands in the root's own schedule and
%%% proves the deposit or payout itself (paralith-mono products/bridge/PAR.md).
%%% So a root with `chains => [arweave]' runs only its fast ledgers and its
%%% membership. `status', `keys' and `chain-sig' take `root=<pusd>' (default
%%% the first root); `root-endorse' goes to the root its certificate targets;
%%% `nudge' reaches every loop.
-module(dev_bridge_attestor).
-implements(<<"bridge-attestor@1.0">>).
-export([device_info/1, start/3, status/3, keys/3, nudge/3, root_endorse/3, chain_sig/3]).
-export([successor_ok/3]).
-export([withdrawal_signature/5, minted/3]).
-device_libraries([lib_bridge_replica, lib_arweave_scheduler_blocks, lib_bridge_bls]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(NAME, {<<"bridge-attestor@1.0">>, loop}).
%% What requests read without the loop (the chain signatures the last pass
%% made, the public keys, the status): a flood of readers never queues behind
%% (or delays) a pass.
-define(SERVED, dev_bridge_attestor_served).
-define(RESEND_MS, 60000).
-define(ARWEAVE_RESEND_MS, 1800000).
%% Root move certificates planned per lane per pass (`move_root_plans/5').
-define(MOVE_PLAN_LIMIT, 64).
%% The largest root-endorse request the loop will see, as the decoded
%% message's external term size. A real one is an ANS-104 intent whose
%% operation fits a carrier (bridge-root caps it at 2,048 bytes): with its
%% 512-byte owner and signature, both encoded, it measures under 8 KiB
%% (root_endorse_bound_test), so twice that refuses nothing legitimate.
-define(ENDORSE_MAX_BYTES, 16384).
-define(AUTHOR_SIGNATURES, [<<"rsa-pss-sha256">>, <<"rsa-pss-sha512">>]).
%% pusd.lua MAX_FAST_LEDGERS: active ledgers, and peers one ledger accepts.
-define(MAX_FAST_LEDGERS, 16).
%% The chains a node scans and signs for. `arweave' is not one of them.
-define(SCANNED_CHAINS, [<<"base">>, <<"solana">>, <<"sui">>]).
%% What each of several roots holds for itself, never shared (`roots/1').
-define(ROOT_FILES, [<<"state-file">>, <<"follow-file">>, <<"replica-dir">>]).
-define(ROOT_FILE_DEFAULTS, [<<"bridge-state.json">>, <<"bridge-follow.json">>, <<"bridge-replica">>]).
-define(ROOT_OWN, [<<"pusd">>, <<"fast-ledgers">>, <<"chains">> | ?ROOT_FILES]).

device_info(_) ->
    #{ exports => [<<"start">>, <<"status">>, <<"keys">>, <<"nudge">>,
        <<"root-endorse">>, <<"chain-sig">>] }.

%%% Endpoints -----------------------------------------------------------------

%% @doc The node `start' hook: spawn the loop once, hand the node message back.
%% Never fails: a bridge problem must not stop the node from booting.
%%
%% The configuration and the loop's options come from `Opts', the node's own
%% message, never from the request: `start' is also reachable over HTTP, and a
%% request must not choose what the loop runs or where it writes. The hook's
%% `hashpath' override is dropped, so the loop runs with the node message as
%% the hook was given it.
start(_Base, Req, Opts) ->
    NodeMsg = hb_maps:get(<<"body">>, Req, Opts, Opts),
    LoopOpts = maps:remove(<<"hashpath">>, Opts),
    Roots = try roots(config(LoopOpts))
            catch C:R:T -> ?event(bridge, {start_failed, element(2, failure(C, R, T))}), []
            end,
    % Each root starts, or fails to, alone.
    lists:foreach(fun({Slot, Cfg}) ->
        try start_loop(Slot, Cfg, LoopOpts)
        catch Class:Reason:Trace ->
            ?event(bridge, {start_failed, Slot, element(2, failure(Class, Reason, Trace))})
        end
    end, Roots),
    {ok, #{ <<"body">> => NodeMsg }}.

start_loop(Slot, Cfg = #{ <<"pusd">> := _, <<"scheduler-url">> := _ }, Opts) ->
    case hb_name:lookup(loop_name(Slot)) of
        Pid when is_pid(Pid) -> ok;
        _ ->
            % Roots may share one keys file: made here, once, before any loop
            % reads it.
            _ = load_keys(maps:get(<<"keys-file">>, Cfg, <<"bridge-keys.json">>)),
            Pid = spawn(fun() -> init(Slot, Cfg, Opts) end),
            hb_name:register(loop_name(Slot), Pid)
    end;
start_loop(Slot, _Cfg, _Opts) ->
    ?event(bridge, {not_configured, Slot}).

status(_Base, Req, Opts) -> served(root_slot(Req, Opts), status).

%% @doc The public keys and possession proof, made once when the loop starts.
keys(_Base, Req, Opts) -> served(root_slot(Req, Opts), keys).

served(Row) -> served(1, Row).

served(Slot, Row) ->
    try ets:lookup(served_table(Slot), Row) of
        [{Row, Answer}] -> {ok, json(Answer)};
        [] -> {error, <<"The bridge loop is not running on this node">>}
    catch error:badarg -> {error, <<"The bridge loop is not running on this node">>}
    end.

%% A nudge only brings a pass forward, so it reaches every loop.
nudge(_Base, _Req, Opts) ->
    Loops = [Pid || {Slot, _} <- slots(Opts), Pid <- [hb_name:lookup(loop_name(Slot))], is_pid(Pid)],
    case Loops of
        [] -> {error, <<"The bridge loop is not running on this node">>};
        _ ->
            lists:foreach(fun(Pid) -> Pid ! nudge end, Loops),
            {ok, json(#{ <<"ok">> => true })}
    end.

%% @doc Endorse an independently signed root operation. The loop chooses its
%% configured root and verified replica; the requester supplies no state or
%% committee. The answer is this member's BLS endorsement, one share of the
%% committee's aggregate: not an on-chain vote or publication, and never a
%% signature by the node's AO wallet.
root_endorse(_Base, Req, Opts) ->
    Candidate = hb_maps:get(<<"certificate">>, Req,
        hb_maps:get(<<"body">>, Req, Req, Opts), Opts),
    Message = case Candidate of
        M when is_map(M) -> M;
        _ -> Req
    end,
    Signed = case endorsable(Message, Opts) of
        true -> hb_message:with_only_committed(Message, Opts);
        false -> refused
    end,
    case Signed of
        {ok, Committed} ->
            Slot = root_slot(maps:get(<<"target">>, Committed, undefined), Opts),
            Reads = #{ ledger_spawns => ledger_spawns(Committed, Opts),
                genesis => genesis_read(Committed, Opts) },
            case endorse_from(Slot, Committed, Reads) of
                {ok, Endorsement} -> {ok, json(Endorsement)};
                Error -> Error
            end;
        _ -> {error, <<"A signed root operation is required">>}
    end.

%% @doc A registration is endorsed on the registering ledger's own spawn, read
%% by this node, here and not in the loop (a read may wait on the network):
%% from its store, else from the ledger's node as this node's `fast-ledgers'
%% configures it. Only for a `Ledger-Register' whose author is the scheduler
%% it names, and only a ledger this node is configured to read. What comes
%% back is what the spawn's signature vouches for, never the request's.
ledger_spawns(Message, Opts) ->
    try
        Payload = hb_private:reset(hb_message:uncommitted(Message)),
        <<"Ledger-Register">> = root_field(<<"action">>, Payload),
        Ledger = root_field(<<"ledger">>, Payload),
        true = valid_root_address(Ledger),
        Author = root_field(<<"author">>, Payload),
        Author = payload_authority(Payload),
        {_, Cfg} = root_config(maps:get(<<"target">>, Message, undefined), Opts),
        [Spec] = [S || {K, S} <- maps:to_list(maps:get(<<"fast-ledgers">>, Cfg, #{})),
            hb_util:to_lower(K) =:= hb_util:to_lower(Ledger)],
        Proc = #{} = lib_bridge_replica:spawned(Ledger, fast_ledger_node(Spec, Cfg), Opts),
        #{Ledger => #{
            root => hb_ao:get(<<"root-token">>, Proc, undefined, Opts),
            module => hb_ao:get(<<"module-commitment">>, Proc, undefined, Opts),
            schedulers => lib_bridge_replica:schedulers(Proc, Opts),
            authority => hb_ao:get(<<"ledger-authority">>, Proc, none, Opts)}}
    catch _:_ -> #{}
    end.

%%% Genesis -------------------------------------------------------------------

%% @doc A `Genesis-Seal' is endorsed only when this node's own read of the
%% frozen predecessor reproduces it (paralith-mono LEDGERS_V3.md 16 step 6,
%% 21.3): the genesis `bridge.genesis-plan' plans, built from the old root and
%% lanes as this node computes them, at the final slot each was frozen at.
%% `#{digest, rows, supply}', or `none' for anything else or any read that
%% fails: a seal is then refused.
%%
%% `bridge.genesis-plan' (the operator's own, never the request's):
%% `{"root": {"pid", "slot", "node"}, "lanes": [{"pid", "slot", "successor",
%% "node", "old-node"}], "funder"}'. Lists, not maps keyed by process ID:
%% config keys arrive lowercased. Each frozen process is computed by this
%% node from its scheduler's verified assignments (`lib_bridge_replica', as
%% any remote process is), reached at its `old-node' (a lane's), else its
%% `node', else `scheduler-url': transport only, nothing it serves is used
%% unverified.
genesis_read(Message, Opts) ->
    try
        Payload = hb_private:reset(hb_message:uncommitted(Message)),
        <<"Genesis-Seal">> = root_field(<<"action">>, Payload),
        {_, Cfg} = root_config(maps:get(<<"target">>, Message, undefined), Opts),
        Plan = #{} = maps:get(<<"genesis-plan">>, Cfg),
        maps:get(root, genesis_of(Plan, fun(E) -> frozen(E, Cfg, Opts) end))
    catch _:_ -> none
    end.

frozen(E = #{ <<"pid">> := Pid, <<"slot">> := Slot }, Cfg, Opts) ->
    Url = maps:get(<<"old-node">>, E, maps:get(<<"node">>, E, maps:get(<<"scheduler-url">>, Cfg, undefined))),
    #{ pid => Pid, state => frozen_state(Pid, hb_util:int(Slot), Url, frozen_args(Cfg, Opts)) }.

%% Where and how long the frozen processes are computed: their replicas in
%% `<replica-dir>/genesis', brought forward within the pass's budget, so a
%% process far behind takes several passes, never a whole one.
frozen_args(Cfg, Opts) ->
    Dir = hb_util:bin(maps:get(<<"replica-dir">>, Cfg, <<"bridge-replica">>)),
    Budget = hb_util:int(maps:get(<<"replica-budget-ms">>, Cfg, 20000)),
    #{ opts => Opts, dir => <<Dir/binary, "/genesis">>,
        deadline => erlang:monotonic_time(millisecond) + Budget }.

%% The genesis a plan names, read through `Frozen': the new root's, and each
%% successor ledger's by its ID.
genesis_of(Plan, Frozen) ->
    Root = Frozen(maps:get(<<"root">>, Plan)),
    Lanes = [ (Frozen(L))#{ successor => maps:get(<<"successor">>, L) }
        || L <- maps:get(<<"lanes">>, Plan) ],
    {RootRows, Ledgers} = genesis_rows(Root, Lanes, maps:get(<<"funder">>, Plan)),
    #{ root => genesis_digest(RootRows),
        ledgers => maps:map(fun(_, Rows) -> genesis_digest(Rows) end, Ledgers) }.

%% @doc The genesis rows, as `ledgers-v3-migrate.mjs' buildPlan makes them.
%% The new root's: every old root balance but the old lanes' escrow; for each
%% old lane, its holders' total to its successor, its balances held by other
%% old lanes (old floats) to the funder, and what it published no balance
%% for (the in-flight pool) to the old root's treasury. Each successor
%% ledger's: the old lane's holders, each keeping its balance. Every equation
%% it checks must hold, or there is no genesis.
genesis_rows(#{ pid := RootPid, state := RootState }, Lanes, Funder) ->
    true = valid_root_address(Funder),
    Info = genesis_json(maps:get(<<"bridgeinfo">>, RootState, <<"{}">>)),
    Treasury = maps:get(<<"treasury">>, Info),
    true = valid_root_address(Treasury),
    Old = [ P || #{ pid := P } <- Lanes ],
    RootBalances = genesis_balances(RootState),
    Supply = genesis_int(maps:get(<<"totalsupply">>, RootState)),
    Supply = lists:sum(maps:values(RootBalances)),
    Rows0 = maps:filter(fun(Who, Q) -> Q > 0 andalso not lists:member(Who, Old) end,
        RootBalances),
    {Rows, Ledgers} = lists:foldl(
        fun(#{ pid := Lane, state := State, successor := New }, {Acc, LAcc}) ->
            true = valid_root_address(New),
            RootPid = maps:get(<<"root">>, genesis_json(maps:get(<<"laneinfo">>, State))),
            Balances = genesis_balances(State),
            LaneSupply = genesis_int(maps:get(<<"totalsupply">>, State)),
            Escrow = maps:get(Lane, RootBalances, 0),
            LaneSupply = Escrow,
            {Holders, Peers} = maps:fold(
                fun(_, 0, HP) -> HP;
                   (Who, Q, {H, P}) ->
                        false = lists:member(Who, [Lane, RootPid]),
                        case lists:member(Who, Old) of
                            true -> {H, P + Q};
                            false -> true = valid_root_address(Who), {H + Q, P}
                        end
                end, {0, 0}, Balances),
            Pool = LaneSupply - lists:sum(maps:values(Balances)),
            true = Pool >= 0,
            Kept = lists:sort([ {Who, Q} || {Who, Q} <- maps:to_list(Balances), Q > 0,
                not lists:member(Who, Old) ]),
            false = maps:is_key(New, LAcc),
            {genesis_add(New, Holders, genesis_add(Treasury, Pool, genesis_add(Funder, Peers, Acc))),
                LAcc#{ New => Kept }}
        end, {Rows0, #{}}, Lanes),
    Supply = lists:sum(maps:values(Rows)),
    Reserves = [ genesis_int(maps:get(<<"reserve">>, T, <<"0">>))
        || C <- maps:values(maps:get(<<"chains">>, Info, #{})), is_map(C),
           T <- maps:values(maps:get(<<"tokens">>, C, #{})), is_map(T) ],
    Supply = lists:sum(Reserves),
    {lists:sort([ {Who, Q} || {Who, Q} <- maps:to_list(Rows), Q > 0 ]), Ledgers}.

genesis_add(_Who, 0, Rows) -> Rows;
genesis_add(Who, Q, Rows) when Q > 0 -> maps:update_with(Who, fun(V) -> V + Q end, Q, Rows).

%% @doc pusd_v3.lua's genesis digest: sha256, lowercase hex, of every
%% `<account>:<quantity>\n' in ascending order, whatever the paging; with
%% the row count and supply the seal names beside it.
genesis_digest(Rows) ->
    Lines = [ <<Who/binary, ":", (integer_to_binary(Q))/binary, "\n">> || {Who, Q} <- Rows ],
    #{ digest => hb_util:to_lower(binary:encode_hex(crypto:hash(sha256, Lines))),
        rows => length(Rows), supply => lists:sum([ Q || {_, Q} <- Rows ]) }.

%% Every published balance of a frozen state, address -> atoms: the
%% `balances-<n>' buckets its fold geometry names (256 without one).
genesis_balances(State) ->
    lists:foldl(
        fun(N, Acc) ->
            Bucket = genesis_json(maps:get(<<"balances-", (integer_to_binary(N))/binary>>, State, <<"{}">>)),
            maps:fold(fun(Who, V, A) ->
                    Q = genesis_int(V),
                    maps:update_with(Who, fun(X) -> X + Q end, Q, A)
                end, Acc, Bucket)
        end, #{}, lists:seq(0, genesis_width(maps:get(<<"buckets">>, State, absent)) - 1)).

genesis_json(V) when is_map(V) -> V;
genesis_json(V) when is_binary(V) -> #{} = hb_json:decode(V).

%% A quantity as published: an integer, or its digits, possibly JSON-quoted.
genesis_int(V) when is_integer(V), V >= 0 -> V;
genesis_int(V) when is_binary(V) ->
    N = binary_to_integer(binary:replace(V, <<"\"">>, <<>>, [global])),
    true = N >= 0,
    N.

%% @doc The keys a genesis reads of `Pid', as this node computes it from the
%% assignments its scheduler signed (reached at `Url'), at exactly `Slot':
%% the replica must be caught up and at that slot, the schedule's head, or
%% the process is not frozen there and nothing is read. Not computable yet
%% (catching up, unreachable) or not frozen there throws `{genesis, Why}'.
frozen_state(Pid, Slot, Url, Args) ->
    is_binary(Url) orelse throw({genesis, <<"no node to read ", Pid/binary, " from">>}),
    {State, ROpts} =
        case lib_bridge_replica:view(Pid, Url, Args) of
            {ok, S, R, #{ slot := Slot, stopped := null }} -> {S, R};
            {ok, _, _, #{ slot := At, stopped := null }} ->
                throw({genesis, iolist_to_binary(io_lib:format(
                    "~s is at slot ~p, not frozen at ~p", [Pid, At, Slot]))});
            {ok, _, _, #{ stopped := Why }} -> throw({genesis, frozen_why(Pid, Why)});
            {not_yet, Why} -> throw({genesis, frozen_why(Pid, Why)})
        end,
    Read = fun(K) ->
        case hb_ao:get(K, State, not_found, ROpts) of
            V when is_binary(V); is_integer(V); is_map(V) -> {K, V};
            _ -> {K, absent}
        end
    end,
    Head = maps:from_list([ Read(K) || K <- [<<"totalsupply">>, <<"bridgeinfo">>,
        <<"laneinfo">>, <<"buckets">>] ]),
    Buckets = maps:from_list([ Read(<<"balances-", (integer_to_binary(N))/binary>>)
        || N <- lists:seq(0, genesis_width(maps:get(<<"buckets">>, Head)) - 1) ]),
    maps:filter(fun(_, V) -> V =/= absent end, maps:merge(Head, Buckets)).

frozen_why(Pid, Why) ->
    <<Pid/binary, " not computed to its final slot yet: ", (hb_util:bin(Why))/binary>>.

genesis_width(absent) -> 256;
genesis_width(Buckets) ->
    case genesis_json(Buckets) of
        #{ <<"balances-">> := #{ <<"n0">> := N0, <<"level">> := L, <<"split">> := S } } ->
            (genesis_int(N0) bsl genesis_int(L)) + genesis_int(S);
        _ -> 256
    end.

%% @doc Vote to seal each successor ledger's staged genesis (pusd_v3.lua
%% `Genesis-Seal' on a ledger: a majority of its attestors) once what it
%% staged is exactly the genesis this node computes for it from the frozen
%% old root and lanes, by the same rule as the root's seal. The frozen
%% computation is kept: it can no longer change. A ledger's node is the
%% plan's `node' for its lane, else `scheduler-url'. Each vote is sent once.
seal_ledger_geneses(St = #{ cfg := Cfg }) ->
    case maps:get(<<"genesis-plan">>, Cfg, undefined) of
        Plan = #{} ->
            {Ledgers, St1} = ledger_geneses(Plan, St),
            lists:foldl(
                fun(Lane, Acc) -> seal_ledger_genesis(Lane, Ledgers, Acc) end,
                St1, as_list(maps:get(<<"lanes">>, Plan, [])));
        undefined -> St;
        _ -> St#{ genesis_error => <<"bridge.genesis-plan is not a map">> }
    end.

ledger_geneses(Plan, St) ->
    {Geneses, St1} = plan_geneses(Plan, St),
    {maps:get(ledgers, Geneses, #{}), St1}.

%% The geneses `bridge.genesis-plan' gives, computed once from the frozen old
%% root and lanes (`genesis_of/2'). While they cannot be read, none, and why
%% is the pass's `last-error' (`genesis_error').
plan_geneses(Plan, St = #{ opts := Opts }) ->
    case maps:get(genesis_plan, St, undefined) of
        {Plan, Geneses} -> {Geneses, maps:remove(genesis_error, St)};
        _ ->
            try genesis_of(Plan, fun(E) -> frozen(E, maps:get(cfg, St), Opts) end) of
                Geneses -> {Geneses, maps:remove(genesis_error,
                    St#{ genesis_plan => {Plan, Geneses} })}
            catch throw:{genesis, Why} ->
                {#{}, St#{ genesis_error => <<"bridge.genesis-plan: ", Why/binary>> }};
            Class:Reason ->
                {#{}, St#{ genesis_error => iolist_to_binary(io_lib:format(
                    "bridge.genesis-plan cannot be computed: ~0p", [{Class, Reason}])) }}
            end
    end.

%% @doc Author the root's `Genesis-Seal' (a committee certificate), as the
%% ledgers' seals are voted: once the root this node follows publishes a
%% `staging' genesis (`Staged', from the verified replica) that is exactly the
%% one `bridge.genesis-plan' computes here, digest, rows and supply. Planned under
%% `root-genesis-seal:<digest>', so a digest is certified once; the other
%% members endorse it only on their own computation (`genesis_read/2').
%% Anything else, or no plan, plans nothing.
seal_root_genesis(Staged, St = #{ cfg := Cfg }) ->
    case maps:get(<<"genesis-plan">>, Cfg, undefined) of
        Plan = #{} ->
            {Geneses, St1} = plan_geneses(Plan, St),
            case maps:find(root, Geneses) of
                {ok, Mine = #{ digest := Digest }} ->
                    case ledger_seal(Staged, Mine) of
                        {ok, Tags} -> committee_plan(<<"root-genesis-seal:", Digest/binary>>, Tags, St1);
                        none -> St1
                    end;
                error -> St1
            end;
        undefined -> St;
        _ -> St#{ genesis_error => <<"bridge.genesis-plan is not a map">> }
    end.

seal_ledger_genesis(Lane = #{ <<"successor">> := Ledger }, Ledgers, St = #{ cfg := Cfg, opts := Opts }) ->
    Node = maps:get(<<"node">>, Lane, maps:get(<<"scheduler-url">>, Cfg, undefined)),
    case maps:find(Ledger, Ledgers) of
        {ok, Mine} ->
            case ledger_seal(staged_genesis(Node, Ledger, Opts), Mine) of
                {ok, Tags} ->
                    Key = <<"genesis-seal:", Ledger/binary, ":", (maps:get(digest, Mine))/binary>>,
                    guard(Key, St, fun() ->
                        once(Key, St, fun() -> send_lane(Ledger, Node, Tags, St) end)
                    end);
                none -> St
            end;
        error -> St
    end;
seal_ledger_genesis(_Lane, _Ledgers, St) -> St.

%% @doc The `Genesis-Seal' tags for a staged genesis (a ledger's vote, or the
%% root's certificate), only when what it staged is exactly `Mine'.
ledger_seal(#{ <<"status">> := <<"staging">> } = Staged, Mine = #{ digest := Digest }) ->
    Tags = #{ <<"action">> => <<"Genesis-Seal">>,
        <<"genesisdigest">> => maps:get(<<"digest">>, Staged, null),
        <<"rows">> => hb_util:bin(maps:get(<<"rows">>, Staged, null)),
        <<"supply">> => hb_util:bin(maps:get(<<"supply">>, Staged, null)) },
    case genesis_evidence(Tags, Mine) of
        true -> {ok, Tags#{ <<"genesisdigest">> => Digest }};
        false -> none
    end;
ledger_seal(_Staged, _Mine) -> none.

%% A ledger's published `genesis', as its node serves it; `none' when it
%% cannot be read.
staged_genesis(Node, Ledger, Opts) ->
    try
        {ok, Res} = hb_http:get(Node, #{
            <<"path">> => <<"/", Ledger/binary, "~process@1.0/now/genesis">>,
            <<"accept">> => <<"application/json">> }, Opts),
        Body = case Res of
            #{ <<"body">> := B } -> B;
            B when is_binary(B) -> B
        end,
        genesis_json(unwrap_json(hb_json:decode(Body)))
    catch _:_ -> none
    end.

%% A published key is JSON text, which a node may serve as a JSON string.
unwrap_json(B) when is_binary(B) -> hb_json:decode(B);
unwrap_json(V) -> V.

%% @doc A seal matches this node's own genesis exactly: digest, rows and
%% supply.
genesis_evidence(_P, none) -> false;
genesis_evidence(P, #{ digest := Digest, rows := Rows, supply := Supply }) ->
    hb_util:to_lower(root_field(<<"genesisdigest">>, P)) =:= Digest andalso
        root_field(<<"rows">>, P) =:= integer_to_binary(Rows) andalso
        root_field(<<"supply">>, P) =:= integer_to_binary(Supply).

%% @doc What may queue on the loop at all: a request no larger than a real
%% intent can be, carrying an RSA-PSS signature (the only kind an author's
%% intent has). Everything else is refused here, at no cost to the loop.
endorsable(Message, Opts) ->
    try
        true = erlang:external_size(Message) =< ?ENDORSE_MAX_BYTES,
        Commitments = hb_maps:get(<<"commitments">>, Message, #{}, Opts),
        lists:any(fun(C) -> is_map(C) andalso
            lists:member(maps:get(<<"type">>, C, undefined), ?AUTHOR_SIGNATURES)
        end, maps:values(Commitments))
    catch _:_ -> false
    end.

%% @doc This member's own chain signature for one record its last pass
%% verified: `withdrawal=<id>' (a pending withdrawal's release on its chain) or
%% `proposal=<id>' (an applied membership, migration or administration change
%% it was a prior member for, one signature per chain). Never computed for a
%% request: answered only from what the pass already signed, so a claimer can
%% neither make the node sign anything nor make it work for an answer.
chain_sig(_Base, Req, Opts) ->
    Query = fun(K) -> hb_maps:get(K, Req, undefined, Opts) end,
    Lookup = case {Query(<<"withdrawal">>), Query(<<"proposal">>)} of
        {W, undefined} when is_binary(W) -> {withdrawal, W};
        {undefined, P} when is_binary(P) -> {proposal, P};
        _ -> invalid
    end,
    case Lookup of
        invalid -> {error, #{<<"status">> => 400, <<"body">> => <<"Name one withdrawal or one proposal">>}};
        _ ->
            case served_chain_sig(root_slot(Req, Opts), Lookup) of
                {ok, Answer} -> {ok, json(Answer)};
                _ -> {error, #{<<"status">> => 404, <<"body">> => <<"No chain signature for that record">>}}
            end
    end.

%% @doc Endorse `Message' from the snapshot root `Slot''s loop last
%% published (`snapshot/1'), in the caller's process: a request never queues
%% behind a pass, so a long pass or a replay cannot time it out.
endorse_from(Slot, Message, Reads) ->
    case is_pid(hb_name:lookup(loop_name(Slot))) of
        false -> {error, <<"The bridge loop is not running on this node">>};
        true ->
            case catch ets:lookup(served_table(Slot), endorse) of
                [{endorse, Snapshot}] -> endorse(Message, maps:merge(Snapshot, Reads));
                _ -> {error, <<"Verified root state is not available">>}
            end
    end.

json(Term) ->
    #{ <<"content-type">> => <<"application/json">>, <<"body">> => hb_json:encode(Term) }.

config(Opts) ->
    case hb_opts:get(bridge, #{}, Opts) of
        Cfg when is_map(Cfg) -> Cfg;
        _ -> #{}
    end.

%%% Roots ---------------------------------------------------------------------

%% @doc Every root this node attests, each `{Slot, Cfg}': `bridge' itself, or
%% each of `bridge.roots' over the rest of `bridge'. A slot is the root's
%% place in the configured list, and names its loop and its served rows.
roots(Cfg) ->
    case maps:get(<<"roots">>, Cfg, undefined) of
        undefined -> [{1, only_chains(Cfg)}];
        Listed ->
            Own = as_list(Listed),
            distinct_roots(lists:zip(lists:seq(1, length(Own)), Own),
                maps:remove(<<"roots">>, Cfg), [])
    end.

%% A root is skipped, not merged, when it names no `pusd' or repeats an
%% earlier root's `pusd' or files: two loops on one state file would each
%% overwrite the other's cursors.
distinct_roots([], _Shared, Acc) -> lists:reverse(Acc);
distinct_roots([{Slot, Own} | Rest], Shared, Acc) ->
    Cfg = case Own of
        #{ <<"pusd">> := Pusd } when is_binary(Pusd) -> root_cfg(Shared, Own, Pusd);
        _ -> invalid
    end,
    Taken = [V || {_, C} <- Acc, K <- [<<"pusd">> | ?ROOT_FILES], V <- [maps:get(K, C)]],
    case Cfg =/= invalid andalso
            [V || K <- [<<"pusd">> | ?ROOT_FILES], V <- [maps:get(K, Cfg)], lists:member(V, Taken)] of
        [] -> distinct_roots(Rest, Shared, [{Slot, Cfg} | Acc]);
        _ ->
            ?event(bridge, {root_not_started, Slot}),
            distinct_roots(Rest, Shared, Acc)
    end.

%% A shared file name is never a root's own, only the base of it.
root_cfg(Shared, Own, Pusd) ->
    Files = maps:from_list([{K, root_file(maps:get(K, Shared, Default), Pusd)}
        || {K, Default} <- lists:zip(?ROOT_FILES, ?ROOT_FILE_DEFAULTS), not maps:is_key(K, Own)]),
    only_chains(maps:merge(maps:merge(maps:without(?ROOT_OWN, Shared), Files), Own)).

%% `<dir>/<name>-<root><ext>'.
root_file(Path0, Root) ->
    Path = hb_util:bin(Path0),
    Ext = hb_util:bin(filename:extension(Path)),
    <<(binary:part(Path, 0, byte_size(Path) - byte_size(Ext)))/binary, "-", Root/binary, Ext/binary>>.

%% @doc A root's config holds only the scanned chains it runs on (`chains'):
%% the rest are neither scanned, nor signed for, nor their RPC files read.
only_chains(Cfg) ->
    Chains = [hb_util:bin(C) || C <- as_list(maps:get(<<"chains">>, Cfg, ?SCANNED_CHAINS))],
    maps:without([C || C <- ?SCANNED_CHAINS, not lists:member(C, Chains)], Cfg).

%% A config list arrives as a list, or from some loaders as a map keyed 1..N.
as_list(L) when is_list(L) -> L;
as_list(M) when is_map(M) -> hb_util:message_to_ordered_list(M).

%% @doc Does this node certify, sign or mint for `Chain' on this root? Only a
%% chain it scans: never `arweave', whose own transactions prove themselves.
attested_chain(Chain, Cfg) ->
    lists:member(Chain, ?SCANNED_CHAINS) andalso maps:is_key(Chain, Cfg).

slots(Opts) ->
    try roots(config(Opts)) catch _:_ -> [] end.

%% @doc The root a request names (`root=<pusd>', or a certificate's target):
%% a configured root, or where its loop has followed it since. Else the first.
root_slot(Req, Opts) when is_map(Req) ->
    root_slot(hb_maps:get(<<"root">>, Req, undefined, Opts), Opts);
root_slot(Root, Opts) -> element(1, root_config(Root, Opts)).

root_config(Root, Opts) ->
    Slots = slots(Opts),
    Named = [S || S = {Slot, Cfg} <- Slots, Root =/= undefined,
        maps:get(<<"pusd">>, Cfg, undefined) =:= Root orelse attesting(Slot) =:= Root],
    case Named ++ Slots of
        [First | _] -> First;
        [] -> {1, config(Opts)}
    end.

%% The root a loop attests now, from the status it serves.
attesting(Slot) ->
    try ets:lookup(served_table(Slot), status) of
        [{status, #{ <<"pusd">> := Pusd }}] -> Pusd;
        _ -> undefined
    catch error:badarg -> undefined
    end.

%% The first root keeps the names a single-root node always had.
loop_name(1) -> ?NAME;
loop_name(Slot) -> {<<"bridge-attestor@1.0">>, loop, Slot}.

served_table(1) -> ?SERVED;
served_table(Slot) -> list_to_atom(atom_to_list(?SERVED) ++ "_" ++ integer_to_list(Slot)).

%%% The loop ------------------------------------------------------------------

init(Cfg0, Opts) -> init(1, Cfg0, Opts).

init(Slot, Cfg0, Opts) ->
    % Its replicas load behind the node's listener, never ahead of it.
    hb_http_server:await_listener(120000),
    St = (initial_state(Cfg0, Opts))#{ slot => Slot },
    ?event(bridge, {started, Slot, {ao, maps:get(me, St)}}),
    serve(Slot, {keys, maps:get(public, St)}),
    self() ! pass,
    loop(St).

initial_state(Cfg0, Opts) ->
    Cfg = rpc_files(load_follow(only_chains(Cfg0))),
    Keys = load_keys(maps:get(<<"keys-file">>, Cfg, <<"bridge-keys.json">>)),
    Me = hb_util:human_id(ar_wallet:to_address(hb_opts:get(priv_wallet, no_viable_wallet, Opts))),
    {Cursors, Deposits, Releases} = load_state(Cfg),
    St = #{
        cfg => Cfg, opts => Opts, keys => Keys, me => Me,
        cursors => Cursors, deposits => Deposits, releases => Releases, sent => #{},
        last_pass => 0, last_error => null, member => false, namespace => 0,
        timer => undefined, pass_at => 0, fast_until => 0, nudge => ready,
        skipped => #{}
    },
    St#{ public => public_keys(St) }.

%% Every turn of the loop first publishes what `status' answers, so the row is
%% always the state the loop is in.
loop(St) ->
    serve(maps:get(slot, St, 1), {status, status_view(St)}),
    receive
        pass ->
            Start = os:system_time(millisecond),
            St1 = St#{ timer => undefined, pass_at => Start, found_work => false },
            St2 = try pass(St1)
                  catch C:R:T ->
                      {LastError, Log} = failure(C, R, T),
                      ?event(bridge, Log),
                      St1#{ last_error => LastError }
                  end,
            Now = os:system_time(millisecond),
            St3 = pass_done(Now, St2),
            snapshot(St3),
            publish_chain_sigs(St3),
            Next = next_interval(maps:get(cfg, St3), maps:get(fast_until, St3), Now),
            loop(St3#{ timer => erlang:send_after(Next, self(), pass) });
        nudge ->
            Now = os:system_time(millisecond),
            case nudge_accept(Now, St) of
                ignore -> loop(St);
                {ok, St1} ->
                    %% No timer means a pass is already queued; a timer that already
                    %% fired has queued one too. Either way that pass is soon enough.
                    Timer = maps:get(timer, St1),
                    case Timer =/= undefined andalso erlang:cancel_timer(Timer) =/= false of
                        true ->
                            Delay = max(0, maps:get(pass_at, St1)
                                + cfg_ms(maps:get(cfg, St1), <<"fast-interval">>, 1000) - Now),
                            loop(St1#{ timer => erlang:send_after(Delay, self(), pass) });
                        false ->
                            loop(St)
                    end
            end;
        {root_publication_done, Pid, Result} ->
            case maps:get(root_publication, St, undefined) of
                {Pid, Monitor, Key} ->
                    erlang:demonitor(Monitor, [flush]),
                    Cleared = maps:remove(root_publication, St),
                    Next = case Result of
                        {ok, _} -> Cleared#{sent := (maps:get(sent, St))#{Key => os:system_time(millisecond)},
                            root_publication_error => null};
                        _ -> Cleared#{root_publication_error => publication_error(Result)}
                    end,
                    loop(Next);
                _ -> loop(St)
            end;
        {'DOWN', Monitor, process, _Pid, _Reason} ->
            case maps:get(root_publication, St, undefined) of
                {_, Monitor, _} -> loop((maps:remove(root_publication, St))#{
                    root_publication_error => <<"Root certificate publisher stopped; retained for retry">>});
                _ -> loop(St)
            end
    end.

%% @doc What `root-endorse' answers from, published by the loop after each
%% verified step of a pass (`pass/1', `loop/1'): the last root view it
%% verified, this member's committee plans, its config and keys. Only the
%% root's registered loop publishes: a pass run anywhere else serves nothing.
snapshot(St = #{ root_view := _ }) ->
    Slot = maps:get(slot, St, 1),
    case hb_name:lookup(loop_name(Slot)) =:= self() of
        true ->
            serve(Slot, {endorse,
                maps:with([root_view, committee, lane_peers, cfg, keys, me, opts], St)});
        false -> ok
    end;
snapshot(_St) -> ok.

%% Only the view the last pass verified: a request never moves the replica,
%% so it cannot make the loop fetch or compute. A view behind the root's head
%% endorses too: the root rechecks everything at its own head, and a member
%% that refused while it caught up (after every roll, and whenever its
%% replica lagged) stopped every L1 move, which needs RNG and Paralith or
%% public.
endorse(Message, St) ->
    try
        case maps:get(root_view, St, none) of
            none -> {error, <<"Verified root state is not available">>};
            View -> root_certificate_approval(Message, View, St)
        end
    catch _:_ -> {error, <<"Root certificate endorsement failed">>}
    end.

%% @doc Check the author, committee epoch, actor and next sequence against
%% locally verified state before adding this node's signature. Execution at
%% the root rechecks balances and all action-specific constraints in canonical
%% order. A lane release may certify a rejection receipt when escrow is empty.
%%
%% Every check is named (`check/2'), and a refusal says which one refused:
%% "not eligible" alone left an author unable to tell a stale sequence from
%% a wrong signer.
root_certificate_approval(Message, View, St = #{cfg := Cfg, opts := Opts, me := Me}) ->
    try
        Root = maps:get(<<"pusd">>, Cfg),
        check(<<"target is not this root">>, fun() -> Root = maps:get(<<"target">>, Message) end),
        check(<<"certificate-version">>, fun() ->
            <<"pusd-root/v1">> = maps:get(<<"certificate-version">>, Message) end),
        Author = check(<<"author is not an address">>, fun() ->
            A = maps:get(<<"author">>, Message),
            true = valid_root_address(A),
            A
        end),
        Info = key(<<"bridgeinfo">>, View),
        {Members, Addresses} = check(<<"attestor set">>, fun() ->
            Ms = maps:get(<<"attestors">>, Info),
            As = [maps:get(<<"ao">>, M) || M <- Ms],
            true = length(As) =:= length(lists:usort(As)),
            {Ms, As}
        end),
        check(<<"this node is not in the attestor set">>, fun() ->
            true = lists:member(Me, Addresses) end),
        check(<<"attestor-epoch">>, fun() ->
            Epoch = integer_to_binary(hb_util:int(maps:get(<<"epoch">>, Info))),
            Epoch = maps:get(<<"attestor-epoch">>, Message)
        end),
        Payload = check(<<"field names">>, fun() ->
            P = hb_private:reset(hb_message:uncommitted(Message)),
            true = maps:fold(fun(K, V, Acc) ->
                Acc andalso is_binary(K) andalso is_binary(V) andalso
                    re:run(K, <<"^[a-z][a-z0-9-]*$">>, [{capture, none}]) =:= match
            end, true, P),
            P
        end),
        AuthorURI = hb_committer:uri(Author, Opts),
        Commitments = hb_maps:get(<<"commitments">>, Message, #{}, Opts),
        Codecs = [<<"httpsig@1.0">>, <<"ans104@1.0">>, <<"tx@1.0">>],
        check(<<"commitment device">>, fun() ->
            true = lists:all(fun(C) ->
                lists:member(maps:get(<<"commitment-device">>, C, undefined), Codecs)
            end, maps:values(Commitments))
        end),
        AuthorIDs = [ID || {ID, Commitment} <- maps:to_list(Commitments),
            maps:get(<<"committer">>, Commitment, undefined) =:= AuthorURI,
            lists:member(maps:get(<<"type">>, Commitment, undefined), ?AUTHOR_SIGNATURES),
            lists:member(maps:get(<<"commitment-device">>, Commitment, undefined),
                [<<"httpsig@1.0">>, <<"ans104@1.0">>, <<"tx@1.0">>])],
        check(<<"no signature by the author">>, fun() -> true = AuthorIDs =/= [] end),
        check(<<"signatures do not verify">>, fun() ->
            true = hb_message:verify(Message, all, Opts),
            true = hb_message:verify(Message, #{<<"ids">> => AuthorIDs}, Opts)
        end),
        check(<<"author signature does not cover every field">>, fun() ->
            Covered = hb_message:committed(Message, #{<<"ids">> => AuthorIDs}, Opts),
            true = lists:all(fun(K) -> lists:member(K, Covered) end, maps:keys(Payload))
        end),
        {Action, By} = check(<<"action has no certificate path">>, fun() ->
            A = maps:get(<<"action">>, Payload),
            {A, root_action_author(A)}
        end),
        Account = root_certificate_actor(By, Author, Payload, Info, Addresses),
        % A holder, lane or registrant runs at its account's next sequence; a
        % committee action is keyed by the record it decides and carries none.
        check(<<"root-sequence">>, fun() ->
            true = case By of
                member -> not maps:is_key(<<"root-sequence">>, Payload);
                _ ->
                    Sequence = root_positive_integer(maps:get(<<"root-sequence">>, Payload)),
                    Previous = maps:get(Account, root_intents(View), #{}),
                    Sequence =:= hb_util:int(maps:get(<<"sequence">>, Previous, 0)) + 1
            end
        end),
        % A holder spends what it holds; a lane release is escrow the root
        % checks; a lane's peers and a registration are what THIS member can
        % read for itself; a committee action is what THIS member saw itself.
        check(root_evidence_check(By), fun() ->
            true = case By of
                holder -> root_amount(Action, Payload) =< root_balance(Account, View);
                lane -> lane_evidence(Action, Payload, Info);
                registrant -> registration_evidence(Payload, Info, St);
                member -> committee_evidence(Action, Payload, Info, View, St)
            end
        end),
        % The endorsement is this member's BLS signature over the root
        % domain, and nothing else: the node's AO wallet signs no payload a
        % caller chose.
        Proof = check(<<"bls endorsement">>, fun() ->
            #{} = root_inline_proof(Message, AuthorIDs, Members, St) end),
        {ok, Proof}
    catch
        throw:{refused, Check} ->
            {error, <<"Root operation is not eligible for endorsement: ", Check/binary>>};
        _:_ -> {error, <<"Root operation is not eligible for endorsement">>}
    end.

%% @doc One named check of an endorsement: `Fun''s value, or a refusal naming
%% the check when it crashes (a failed match is how each check says no). A
%% refusal from a check nested inside is kept: it names the narrower one.
check(Name, Fun) ->
    try Fun()
    catch
        throw:{refused, _} = Refused -> throw(Refused);
        _:_ -> throw({refused, Name})
    end.

root_evidence_check(holder) -> <<"amount exceeds the author's balance">>;
root_evidence_check(lane) -> <<"lane evidence">>;
root_evidence_check(registrant) -> <<"registration evidence">>;
root_evidence_check(member) -> <<"committee evidence">>.

%% @doc The aggregate balances map is a checkpoint in patch-mode PUSD. A
%% touched account's scalar is the current value, including an explicit zero.
root_balance(Account, View = {State, ROpts}) ->
    case hb_ao:get(<<"balance-", Account/binary>>, State, not_found, ROpts) of
        not_found ->
            % pusd.lua folds balances into `balances-<n>' (BALANCE_BUCKETS);
            % `balances' is only its checkpoint and reads empty.
            % An empty Lua table publishes as `[]', so either may be a list.
            Bucket = as_map(key(<<"balances-", (integer_to_binary(balance_bucket(Account, View)))/binary>>, View)),
            case maps:find(Account, Bucket) of
                {ok, Atoms} -> hb_util:int(Atoms);
                error -> hb_util:int(maps:get(Account, as_map(key(<<"balances">>, View)), 0))
            end;
        Current -> hb_util:int(Current)
    end.

%% The bucket `Account''s balance is in. A root that publishes `buckets'
%% (`{"hash":"p31","balances-":{n0,level,split}}') folds by linear hashing,
%% pusd.lua's `foldBucket'; one without it by the older fixed 256.
balance_bucket(Account, View) ->
    case as_map(key(<<"buckets">>, View)) of
        #{ <<"hash">> := <<"p31">>, <<"balances-">> := G } when is_map(G) ->
            linear_bucket(Account, hb_util:int(maps:get(<<"n0">>, G, 1)),
                hb_util:int(maps:get(<<"level">>, G, 0)), hb_util:int(maps:get(<<"split">>, G, 0)));
        _ -> fold_bucket(Account, 256)
    end.

%% pusd.lua's linear hash: the address's bytes as a base-31 polynomial mod
%% 1000000007; bucket h mod m (m = n0 * 2^level), or h mod 2m below `split'.
linear_bucket(Account, N0, Level, Split) ->
    H = lists:foldl(fun(B, Acc) -> (Acc * 31 + B) rem 1000000007 end, 0, binary_to_list(Account)),
    M = N0 bsl Level,
    case H rem M of
        B when B < Split -> H rem (2 * M);
        B -> B
    end.

%% pusd.lua's older fold rule: the sum of the address's first four bytes mod `N'.
fold_bucket(<<A, B, C, D, _/binary>>, N) -> (A + B + C + D) rem N;
fold_bucket(Address, N) -> lists:sum(binary_to_list(Address)) rem N.

%% @doc The genesis this node reproduces is `ledgers-v3-migrate.mjs''s for the
%% same frozen root and lanes: the digest below is that script's buildPlan and
%% genesisPages on this fixture. A seal is endorsed only on an exact match,
%% and an equation that does not hold leaves no genesis.
%% @doc The loop authors the root's `Genesis-Seal' itself: a committee plan
%% keyed by the digest, only while the root it follows stages exactly the
%% genesis its own `bridge.genesis-plan' computes. A wrong digest, rows or supply,
%% a sealed or absent genesis, or no plan configured: nothing.
root_genesis_seal_is_authored_on_a_match_test() ->
    Plan = #{ <<"root">> => #{ <<"pid">> => binary:copy(<<"R">>, 43), <<"slot">> => 9 } },
    D = <<"3381b3f4f3bfc32d72df4dbbf2b8f38e8d58888e42a7029e716e0a23c016ce2e">>,
    Mine = #{ digest => D, rows => 6, supply => 1000 },
    St = #{ cfg => #{ <<"genesis-plan">> => Plan }, opts => #{},
        genesis_plan => {Plan, #{ root => Mine, ledgers => #{} }} },
    Staged = fun(Status, Digest, Rows, Supply) -> #{ <<"status">> => Status, <<"digest">> => Digest,
        <<"rows">> => Rows, <<"supply">> => Supply, <<"pages">> => 1 } end,
    Planned = fun(S) -> maps:get(committee, seal_root_genesis(S, St), []) end,
    Key = <<"root-genesis-seal:", D/binary>>,
    ?assertMatch([{Key, #{ <<"action">> := <<"Genesis-Seal">>, <<"genesisdigest">> := D,
        <<"rows">> := <<"6">>, <<"supply">> := <<"1000">> }}],
        Planned(Staged(<<"staging">>, string:uppercase(D), 6, 1000))),
    ?assertEqual([], Planned(Staged(<<"staging">>, binary:copy(<<"0">>, 64), 6, 1000))),
    ?assertEqual([], Planned(Staged(<<"staging">>, D, 5, 1000))),
    ?assertEqual([], Planned(Staged(<<"staging">>, D, 6, 999))),
    ?assertEqual([], Planned(Staged(<<"sealed">>, D, 6, 1000))),
    ?assertEqual([], Planned(not_found)),
    ?assertEqual([], maps:get(committee, seal_root_genesis(Staged(<<"staging">>, D, 6, 1000),
        St#{ cfg => #{} }), [])),
    % A plan it cannot compute (the frozen root unreadable): nothing.
    ?assertEqual([], maps:get(committee, seal_root_genesis(Staged(<<"staging">>, D, 6, 1000),
        maps:remove(genesis_plan, St)), [])).

%% @doc The plan and the follow walk are two keys (bench, 2026-12-13: the walk
%% wrote its start pid over `genesis', the plan's old name, on every load, so
%% no seal ever matched and nothing said why). A follow file and a plan load
%% together, each intact; a plan that is not a map, or that cannot be
%% computed, is the pass's error.
genesis_plan_survives_the_follow_file_test() ->
    Dir = <<"cache-TEST/genesis-plan-follow">>,
    ok = filelib:ensure_dir(<<Dir/binary, "/x">>),
    Follow = <<Dir/binary, "/bridge-follow.json">>,
    [Old, New] = [binary:copy(<<"O">>, 43), binary:copy(<<"N">>, 43)],
    ok = file:write_file(Follow, hb_json:encode(#{ <<"genesis">> => Old, <<"pusd">> => New })),
    Plan = #{ <<"root">> => #{ <<"pid">> => binary:copy(<<"R">>, 43), <<"slot">> => 9 } },
    Cfg = load_follow(#{ <<"pusd">> => Old, <<"follow-file">> => Follow, <<"genesis-plan">> => Plan }),
    ?assertMatch(#{ <<"pusd">> := New, <<"genesis">> := Old, <<"genesis-plan">> := Plan }, Cfg),
    D = <<"3381b3f4f3bfc32d72df4dbbf2b8f38e8d58888e42a7029e716e0a23c016ce2e">>,
    St = #{ cfg => Cfg, opts => #{},
        genesis_plan => {Plan, #{ root => #{ digest => D, rows => 6, supply => 1000 }, ledgers => #{} }} },
    Staged = #{ <<"status">> => <<"staging">>, <<"digest">> => D, <<"rows">> => 6, <<"supply">> => 1000 },
    ?assertMatch(#{ committee := [{_, #{ <<"action">> := <<"Genesis-Seal">> }}] },
        seal_root_genesis(Staged, St)),
    ?assertEqual(<<"bridge.genesis-plan is not a map">>,
        maps:get(genesis_error, seal_root_genesis(Staged, St#{ cfg => Cfg#{ <<"genesis-plan">> => Old } }))),
    Unreadable = seal_ledger_geneses(maps:remove(genesis_plan, St#{ opts => #{ <<"store">> => [] } })),
    ?assertMatch(<<"bridge.genesis-plan", _/binary>>, maps:get(genesis_error, Unreadable)).

genesis_matches_the_migration_plan_test() ->
    Id = fun(C) -> binary:copy(<<C>>, 43) end,
    [R, L1, L2, N1, N2, T, F, A, B, D] = [Id(C) || C <- "RLMnoTFabD"],
    C = <<(binary:copy(<<"c">>, 42))/binary, "_">>,
    J = fun hb_json:encode/1,
    Geo = J(#{ <<"hash">> => <<"p31">>,
        <<"balances-">> => #{ <<"n0">> => 1, <<"level">> => 1, <<"split">> => 0 } }),
    Root = #{ <<"totalsupply">> => <<"1000">>, <<"buckets">> => Geo,
        <<"bridgeinfo">> => J(#{ <<"treasury">> => T, <<"chains">> => #{ <<"base">> =>
            #{ <<"tokens">> => #{ <<"usdc">> => #{ <<"reserve">> => <<"1000">> } } } } }),
        <<"balances-0">> => J(#{ A => <<"100">>, L1 => <<"500">> }),
        <<"balances-1">> => J(#{ D => <<"50">>, L2 => <<"\"350\"">> }) },
    Lane1 = #{ <<"totalsupply">> => <<"500">>, <<"laneinfo">> => J(#{ <<"root">> => R }),
        <<"balances-7">> => J(#{ B => <<"300">>, C => <<"120">>, L2 => <<"30">>, D => <<"0">> }) },
    Lane2 = #{ <<"totalsupply">> => <<"350">>, <<"laneinfo">> => J(#{ <<"root">> => R }),
        <<"balances-3">> => J(#{ A => <<"350">> }) },
    Plan = #{ <<"root">> => #{ <<"pid">> => R, <<"slot">> => 9 }, <<"funder">> => F,
        <<"lanes">> => [#{ <<"pid">> => L1, <<"slot">> => 4, <<"successor">> => N1 },
            #{ <<"pid">> => L2, <<"slot">> => 5, <<"successor">> => N2 }] },
    Of = fun(States) ->
        genesis_of(Plan, fun(#{ <<"pid">> := P }) -> #{ pid => P, state => maps:get(P, States) } end)
    end,
    States = #{ R => Root, L1 => Lane1, L2 => Lane2 },
    #{ root := Genesis, ledgers := Ledgers } = Of(States),
    % Each successor ledger's genesis: the old lane's holders.
    ?assertEqual(#{
        N1 => #{ digest => <<"55ee59d6ca26daccde00f52bce731463c2e4495b5751a37738adb3f619e45f1a">>,
            rows => 2, supply => 420 },
        N2 => #{ digest => <<"5108c00685525595d4cc4d4feaa56a11980246d86b1eeb45bbb7a41ceafac747">>,
            rows => 1, supply => 350 } }, Ledgers),
    % A ledger is voted sealed only once it staged exactly that.
    Staged = fun(Status, Rows) -> #{ <<"status">> => Status, <<"rows">> => Rows,
        <<"supply">> => <<"420">>, <<"digest">> => maps:get(digest, maps:get(N1, Ledgers)) } end,
    ?assertMatch({ok, #{ <<"action">> := <<"Genesis-Seal">>, <<"rows">> := <<"2">>,
        <<"supply">> := <<"420">> }}, ledger_seal(Staged(<<"staging">>, 2), maps:get(N1, Ledgers))),
    ?assertEqual(none, ledger_seal(Staged(<<"staging">>, 1), maps:get(N1, Ledgers))),
    ?assertEqual(none, ledger_seal(Staged(<<"sealed">>, 2), maps:get(N1, Ledgers))),
    ?assertEqual(none, ledger_seal(Staged(<<"staging">>, 2), maps:get(N2, Ledgers))),
    ?assertEqual(none, ledger_seal(none, maps:get(N1, Ledgers))),
    ?assertEqual(#{ digest => <<"3381b3f4f3bfc32d72df4dbbf2b8f38e8d58888e42a7029e716e0a23c016ce2e">>,
        rows => 6, supply => 1000 }, Genesis),
    Seal = fun(Dg, Rows, Supply) -> #{ <<"action">> => <<"Genesis-Seal">>,
        <<"genesis-digest">> => Dg, <<"rows">> => Rows, <<"supply">> => Supply } end,
    Digest = maps:get(digest, Genesis),
    ?assert(genesis_evidence(Seal(string:uppercase(Digest), <<"6">>, <<"1000">>), Genesis)),
    ?assertNot(genesis_evidence(Seal(Digest, <<"5">>, <<"1000">>), Genesis)),
    ?assertNot(genesis_evidence(Seal(Digest, <<"6">>, <<"999">>), Genesis)),
    ?assertNot(genesis_evidence(Seal(binary:copy(<<"0">>, 64), <<"6">>, <<"1000">>), Genesis)),
    ?assertNot(genesis_evidence(Seal(Digest, <<"6">>, <<"1000">>), none)),
    ?assertEqual(member, root_action_author(<<"Genesis-Seal">>)),
    ?assertEqual(holder, root_action_author(<<"Float-Seed">>)),
    % A lane whose supply is not its escrow, a balance more than the lane's
    % supply, and a lane of another root: no genesis.
    [?assertError(_, Of(States#{ L2 => Lane2#{ <<"totalsupply">> => <<"351">> } })),
     ?assertError(_, Of(States#{ L1 => Lane1#{ <<"balances-7">> => J(#{ B => <<"501">> }) } })),
     ?assertError(_, Of(States#{ L2 => Lane2#{ <<"laneinfo">> => J(#{ <<"root">> => T }) } }))],
    % Without the operator's plan, or a process it cannot read, nothing.
    Msg = #{ <<"action">> => <<"Genesis-Seal">>, <<"target">> => R },
    ?assertEqual(none, genesis_read(Msg, #{})),
    ?assertEqual(none, genesis_read(Msg, #{ <<"bridge">> => #{ <<"pusd">> => R,
        <<"genesis-plan">> => Plan }, <<"store">> => [hb_test_utils:test_store()] })).


%% The values are packages/sdk folded-keys.mjs `foldedBucket' for the same
%% addresses and geometries (2026-11-25: the wasm-fast root keeps DA9q's
%% 500,000 PUSD in `balances-0' and every Ledger-Enter read it as 0).
linear_fold_balance_test() ->
    DA9q = <<"DA9qhP25ZPz6MHIhO-7aNHDN3LsTAL7yCKYIkqr13Z8">>,
    Tkq = <<"tkqULqMDeHKXCN79Cm_bDIV560JxXl6pBSmdPgxqwSw">>,
    ?assertEqual(0, linear_bucket(DA9q, 1, 0, 0)),
    ?assertEqual(5, linear_bucket(DA9q, 1, 3, 2)),
    ?assertEqual(5, linear_bucket(DA9q, 2, 2, 5)),
    ?assertEqual(6, linear_bucket(Tkq, 1, 3, 2)),
    Geometry = hb_json:encode(#{ <<"hash">> => <<"p31">>,
        <<"balances-">> => #{ <<"n0">> => 1, <<"level">> => 0, <<"split">> => 0 } }),
    Linear = #{ <<"buckets">> => Geometry,
        <<"balances-0">> => hb_json:encode(#{ DA9q => <<"500000000000">> }) },
    ?assertEqual(500000000000, root_balance(DA9q, {Linear, #{}})),
    ?assertEqual(0, root_balance(Tkq, {Linear, #{}})),
    Fixed = #{ <<"balances-", (integer_to_binary(fold_bucket(DA9q, 256)))/binary>> =>
        hb_json:encode(#{ DA9q => <<"7">> }) },
    ?assertEqual(7, root_balance(DA9q, {Fixed, #{}})).

%% Every account's root-intent row: pusd.lua publishes them folded into
%% `rootintents-<n>' (32 buckets); an older root published one `rootintents'.
root_intents(View) ->
    lists:foldl(fun(N, Acc) ->
            maps:merge(Acc, as_map(key(<<"rootintents-", (integer_to_binary(N))/binary>>, View)))
        end, as_map(key(<<"rootintents">>, View)), lists:seq(0, 31)).

as_map(M) when is_map(M) -> M;
as_map(_) -> #{}.

%% @doc This member's endorsement: its BLS signature over the root domain,
%% under the committee's own tag (dev_bridge_root). The current set must
%% register exactly this node's BLS key for it; a changed key must be
%% installed locally before this node can endorse that epoch. Non-ANS
%% requests have no inline encoding.
root_inline_proof(Message, AuthorIDs, Members, #{keys := Keys, me := Me, opts := Opts}) ->
    Commitments = maps:get(<<"commitments">>, Message),
    ANS = [ID || ID <- AuthorIDs,
        maps:get(<<"commitment-device">>, maps:get(ID, Commitments)) =:= <<"ans104@1.0">>],
    [Member] = [M || M <- Members, maps:get(<<"ao">>, M) =:= Me],
    case {ANS, maps:find(<<"bls">>, Member)} of
        {[], _} -> none;
        {_, error} -> none;
        {[IntentID], {ok, Registered}} ->
            {Secret, Public} = maps:get(bls, Keys),
            Registered = <<"0x", (dev_bridge_attestor_sign:hex(Public))/binary>>,
            {ok, Bytes} = hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
                #{<<"path">> => <<"domain">>, <<"root">> => maps:get(<<"target">>, Message),
                    <<"epoch">> => maps:get(<<"attestor-epoch">>, Message),
                    <<"intent-id">> => IntentID}, Opts),
            #{<<"signer">> => Me, <<"intent-id">> => IntentID,
                <<"signature">> => hb_util:encode(blst_nif:sign(Secret, Bytes, lib_bridge_bls:dst()))}
    end;
root_inline_proof(_Message, _AuthorIDs, _Members, _State) -> none.

%% @doc A root amount or sequence uses the same canonical exact range as Lua.
root_positive_integer(Value) when is_binary(Value) ->
    Number = binary_to_integer(Value),
    true = Number > 0 andalso Number < 9007199254740992,
    Value = integer_to_binary(Number),
    Number.

%% @doc A release carries no quantity of its own: its amount is the sum of its
%% moves, in the contract's one spelling (`id:recipient:quantity' joined by
%% `,', ids strictly ascending). Escrow is the contract's check, not ours: an
%% over-escrow batch must still land so every move gets its rejected receipt.
root_amount(<<"Ledger-Release">>, Payload) ->
    release_total(binary:split(maps:get(<<"moves">>, Payload), <<",">>, [global]), 0, 0);
root_amount(_Action, Payload) ->
    root_positive_integer(maps:get(<<"quantity">>, Payload)).

release_total([], _Last, Total) -> Total;
release_total([Entry | Rest], Last, Total) ->
    [Id, Recipient, Quantity] = binary:split(Entry, <<":">>, [global]),
    Sequence = root_positive_integer(Id),
    true = Sequence > Last andalso valid_root_address(Recipient),
    release_total(Rest, Sequence, Total + root_positive_integer(Quantity)).

valid_root_address(Address) when is_binary(Address), byte_size(Address) =:= 43 ->
    re:run(Address, <<"^[A-Za-z0-9_-]+$">>, [{capture, none}]) =:= match;
valid_root_address(_) -> false.

%% @doc Who authors each root action, as pusd.lua's ROOT_ACTIONS says: a
%% holder, a lane's registered authority, the scheduler a registration names,
%% or a committee member. Anything else has no certificate path and is never
%% endorsed.
root_action_author(<<"Transfer">>) -> holder;
root_action_author(<<"Float-Seed">>) -> holder;
root_action_author(<<"Genesis-Seal">>) -> member;
root_action_author(<<"Ledger-Enter">>) -> holder;
root_action_author(<<"Bridge-Redeem">>) -> holder;
root_action_author(<<"Ledger-Release">>) -> lane;
root_action_author(<<"Ledger-Accepts">>) -> lane;
root_action_author(<<"Ledger-Register">>) -> registrant;
root_action_author(<<"Bridge-Mint">>) -> member;
root_action_author(<<"Ledger-Exit">>) -> member;
root_action_author(<<"Ledger-Move-Root">>) -> member;
root_action_author(<<"Ledger-Peer-Settle">>) -> member;
root_action_author(<<"Bridge-Released">>) -> member;
root_action_author(<<"Ledger-Credited">>) -> member;
root_action_author(<<"Attestor-Apply">>) -> member.

%% @doc Match the contract's actor: the account whose sequence the operation
%% runs under. A root actor is the wallet whose signature authored the
%% operation, and only that: an operation carrying `from-*' stamps is never
%% endorsed (pusd.lua refuses it too).
%% Each check is named (`check/2').
root_certificate_actor(By, Author, Payload, Info, Members) ->
    check(<<"from-* delivery stamps">>, fun() -> [] = root_delivery_stamps(Payload) end),
    root_actor(By, Author, Payload, Info, Members).

root_actor(lane, Author, Payload, Info, _Members) ->
    {Lane, Ledger} = check(<<"ledger is not registered">>, fun() ->
        L = maps:get(<<"ledger">>, Payload),
        {L, maps:get(L, maps:get(<<"ledgers">>, Info))}
    end),
    check(<<"author is not the lane authority">>, fun() -> Author = lane_authority(Ledger) end),
    % pusd.lua ledgerLive: disabled and retired lanes take no certificate.
    check(<<"lane is not live">>, fun() ->
        true = lists:member(maps:get(<<"status">>, Ledger), [<<"active">>, <<"draining">>])
    end),
    Lane;
%% A registration runs under the ledger it registers, signed by the authority
%% it names, else the scheduler it names (pusd.lua rootAccount, by = "registrant").
root_actor(registrant, Author, Payload, _Info, _Members) ->
    Ledger = check(<<"ledger is not an address">>, fun() ->
        L = root_field(<<"ledger">>, Payload),
        true = valid_root_address(L),
        L
    end),
    check(<<"author is not the registration's authority">>, fun() ->
        Author = payload_authority(Payload) end),
    Ledger;
root_actor(member, Author, _Payload, _Info, Members) ->
    check(<<"author is not a committee member">>, fun() -> true = lists:member(Author, Members) end),
    Author;
root_actor(holder, Author, _Payload, _Info, _Members) ->
    Author.

%% @doc One operation field by its normalised name (case, `-' and `_' do not
%% count), present exactly once; `absent' when no spelling of it is.
root_field(Name, Payload) ->
    case [V || {K, V} <- maps:to_list(Payload), root_name(K) =:= Name] of
        [V] -> V;
        [] -> absent
    end.

%% The wallet that authors a ledger's root certificates (pusd.lua
%% laneAuthority): the `ledger-authority' a registration names, else the
%% scheduler it names. A ledger whose node's Ed25519 key schedules it is
%% registered with its node's RSA wallet as its authority.
payload_authority(Payload) ->
    case root_field(<<"ledgerauthority">>, Payload) of
        Authority when is_binary(Authority), Authority =/= <<>> -> Authority;
        _ -> root_field(<<"ledgerscheduler">>, Payload)
    end.

%% The same for a registered lane, as the root publishes it.
lane_authority(Ledger) ->
    case maps:get(<<"authority">>, Ledger, <<>>) of
        Authority when is_binary(Authority), Authority =/= <<>> -> Authority;
        _ -> maps:get(<<"scheduler">>, Ledger)
    end.

root_name(K) ->
    binary:replace(binary:replace(hb_util:to_lower(K), <<"-">>, <<>>, [global]),
        <<"_">>, <<>>, [global]).

%% @doc A committee certificate is endorsed only if this member would author
%% that same decision itself: the operation equals one of this node's own
%% committee plans from its last pass -- a deposit its chain scan found and the
%% root has not minted, a lane exit, move or credit its own lane replica
%% shows, a release its chain scan saw, a proposal its operator approved. One rule for every committee
%% action. Execution at the root rechecks everything in canonical order.
committee_evidence(<<"Ledger-Move-Root">>, P, Info, _View, _St) ->
    lane_move_evidence(P, Info);
committee_evidence(<<"Ledger-Peer-Settle">>, P, Info, _View, St) ->
    peer_settle_evidence(P, Info, maps:get(lane_peers, St, #{}));
committee_evidence(<<"Genesis-Seal">>, P, _Info, _View, St) ->
    genesis_evidence(P, maps:get(genesis, St, none));
committee_evidence(_Action, P, _Info, _View, St) ->
    Want = committee_fields(P),
    lists:any(fun({_, Tags}) -> committee_fields(Tags) =:= Want end, maps:get(committee, St, [])).

%% @doc A move out of a lane is its operator's word: a fast ledger is 100%
%% its operator's, and the root decides only what crosses ledgers. A move is
%% endorsed when the source lane's registered authority authored it, between
%% two registered ledgers. Whether it is accepted is the root's decision, and
%% a refusal is a decision too: the root settles a move from a dead source, to
%% an inactive destination or to one whose `accepts' does not name the source
%% as REJECTED, and the lane refunds the holder. A member that refused to
%% endorse those instead left them locked for good (2026-11-30: every move to
%% or from L3, whose acceptance graph is empty, 98 of them). No member replays
%% the lane to see the move. On 2026-11-30 every member's replica of L2 (27
%% slots a second under the swarm) ran 82,000 slots behind, replaying under
%% one a second, so a majority never saw a move less than about fifty minutes
%% old and moves waited up to 94.
lane_move_evidence(P, Info) ->
    true = only_fields(P, [<<"action">>, <<"source">>, <<"destination">>, <<"moveid">>,
        <<"account">>, <<"quantity">>, <<"moveat">>]),
    Ledgers = maps:get(<<"ledgers">>, Info),
    Source = root_field(<<"source">>, P),
    Destination = root_field(<<"destination">>, P),
    SourceRow = maps:get(Source, Ledgers),
    true = maps:is_key(Destination, Ledgers),
    true = Source =/= Destination,
    true = root_field(<<"author">>, P) =:= lane_authority(SourceRow),
    _ = root_positive_integer(root_field(<<"moveid">>, P)),
    _ = root_positive_integer(root_field(<<"quantity">>, P)),
    true = valid_root_address(root_field(<<"account">>, P)),
    true.

%% @doc A trusted peer pair's reconciliation (pusd.lua Ledger-Peer-Settle):
%% endorsed only when its figures are exactly what this member read itself
%% from both lanes' published `lanepeers', at states its lane replicas
%% verified (`lane_peers/3'): the source's mark `n' for the destination and
%% its total sent through it (`out.delivered'), and the destination's own
%% mark for the source, also `n', and its total applied through it, equal to
%% what was sent. Both must name the other an active peer. A view behind the
%% intent's mark, or ahead of it, does not show the totals at `n' and is no
%% evidence. Unequal totals are a dispute, left on both lanes' published
%% rows: nothing is certified for them.
peer_settle_evidence(P, Info, LanePeers) ->
    true = only_fields(P, [<<"action">>, <<"source">>, <<"destination">>, <<"peerseq">>,
        <<"quantity">>, <<"applied">>]),
    Ledgers = maps:get(<<"ledgers">>, Info),
    Source = root_field(<<"source">>, P),
    Destination = root_field(<<"destination">>, P),
    true = Source =/= Destination,
    true = maps:is_key(Source, Ledgers) andalso maps:is_key(Destination, Ledgers),
    N = root_positive_integer(root_field(<<"peerseq">>, P)),
    Sent = root_positive_integer(root_field(<<"quantity">>, P)),
    Sent = root_positive_integer(root_field(<<"applied">>, P)),
    #{ Source := SourcePeers, Destination := DestinationPeers } = LanePeers,
    #{ Destination := #{ <<"status">> := <<"active">> } } = maps:get(<<"peers">>, SourcePeers),
    #{ Source := #{ <<"status">> := <<"active">> } } = maps:get(<<"peers">>, DestinationPeers),
    #{ Destination := Out } = maps:get(<<"out">>, SourcePeers),
    #{ Source := In } = maps:get(<<"in">>, DestinationPeers),
    N = hb_util:int(maps:get(<<"mark">>, Out)),
    N = hb_util:int(maps:get(<<"mark">>, In)),
    Sent = hb_util:int(maps:get(<<"delivered">>, Out)),
    Sent = hb_util:int(maps:get(<<"applied">>, In)),
    true.

%% @doc Keep lane `Ledger''s published `lanepeers' as its verified replica
%% computed it: the only evidence a peer settlement is endorsed on.
lane_peers(Ledger, LaneView, St) ->
    case key(<<"lanepeers">>, LaneView) of
        Peers when is_map(Peers), map_size(Peers) > 0 ->
            St#{ lane_peers => (maps:get(lane_peers, St, #{}))#{ Ledger => Peers } };
        _ -> St
    end.

%% @doc Is a peer settlement owed that lane `Ledger''s verified state is
%% evidence for? Its published `lanepeers', read as its node serves it, as a
%% hint only (`lane_needed/3'): a mark for a peer, either way, past what the
%% root last settled for the pair.
peer_settle_owed(Ledger, Node, Info, Opts) ->
    try
        {ok, Res} = hb_http:get(Node, #{
            <<"path">> => <<"/", Ledger/binary, "~process@1.0/now/lanepeers">>,
            <<"accept">> => <<"application/json">> }, Opts),
        Peers = json_value(published_value(case Res of
            #{ <<"body">> := B } -> B;
            B when is_binary(B) -> B
        end)),
        Ledgers = maps:get(<<"ledgers">>, Info, #{}),
        Settled = fun(From, To) ->
            Row = maps:get(From, Ledgers, #{}),
            hb_util:int(maps:get(<<"seq">>,
                maps:get(To, as_map(maps:get(<<"peerSettled">>, Row, #{})), #{}), 0))
        end,
        Ahead = fun(Dir, Pair) ->
            lists:any(fun({Peer, Row}) ->
                    is_map(Row) andalso hb_util:int(maps:get(<<"mark">>, Row, 0)) > Settled(Pair(Peer))
                end, maps:to_list(as_map(maps:get(Dir, Peers, #{}))))
        end,
        Ahead(<<"out">>, fun(Peer) -> {Ledger, Peer} end)
            orelse Ahead(<<"in">>, fun(Peer) -> {Peer, Ledger} end)
    catch _:_ -> false
    end.

%% @doc An operation's record fields, names normalised: everything but the
%% certificate's own envelope.
committee_fields(M) ->
    maps:from_list([{root_name(K), V} || {K, V} <- maps:to_list(M),
        not lists:member(root_name(K), [<<"author">>, <<"target">>, <<"certificateversion">>,
            <<"attestorepoch">>, <<"rootsequence">>])]).

%% @doc A lane's own operation, beyond its author (`root_certificate_actor'):
%% a release names escrow the root checks; an acceptance names a peer the
%% root holds (pusd.lua Ledger-Accepts). Adding takes a registered, unretired
%% ledger not yet accepted, while the list has room; removing takes one the
%% list holds. Nothing the root would not change is endorsed.
lane_evidence(<<"Ledger-Release">> = Action, Payload, _Info) ->
    root_amount(Action, Payload) > 0;
lane_evidence(<<"Ledger-Accepts">>, Payload, Info) ->
    true = only_fields(Payload, [<<"action">>, <<"ledger">>, <<"op">>, <<"peer">>]),
    Ledgers = maps:get(<<"ledgers">>, Info),
    Ledger = maps:get(<<"ledger">>, Payload),
    Accepts = maps:get(<<"accepts">>, maps:get(Ledger, Ledgers), []),
    Peer = root_field(<<"peer">>, Payload),
    true = valid_root_address(Peer) andalso Peer =/= Ledger,
    case root_field(<<"op">>, Payload) of
        <<"add">> ->
            PeerRow = maps:get(Peer, Ledgers),
            maps:get(<<"status">>, PeerRow) =/= <<"retired">>
                andalso not lists:member(Peer, Accepts)
                andalso length(Accepts) < ?MAX_FAST_LEDGERS;
        <<"remove">> -> lists:member(Peer, Accepts)
    end.

%% @doc A ledger's self-registration (pusd.lua Ledger-Register), endorsed only
%% on this node's own reading of that ledger's spawn (`ledger_spawns/2'): it
%% names this root as its `root-token', the payload's module as its
%% `module-commitment', and the payload's scheduler as its scheduler. A ledger
%% id the root already holds (registered or retired) is never registered
%% again through us, and a name another scheduler holds is not taken. Fields
%% are exactly ledgerPayload's, in its bounds.
registration_evidence(Payload, Info, St = #{ cfg := Cfg }) ->
    Root = maps:get(<<"pusd">>, Cfg),
    true = only_fields(Payload, [<<"action">>, <<"ledger">>, <<"name">>, <<"module">>,
        <<"ledgerscheduler">>, <<"ledgerauthority">>, <<"schedulerpolicy">>, <<"accepts">>, <<"root">>]),
    Ledger = root_field(<<"ledger">>, Payload),
    Scheduler = root_field(<<"ledgerscheduler">>, Payload),
    Authority = payload_authority(Payload),
    Module = root_field(<<"module">>, Payload),
    Name = root_field(<<"name">>, Payload),
    Policy = root_field(<<"schedulerpolicy">>, Payload),
    true = valid_root_address(Module) andalso valid_root_address(Scheduler)
        andalso valid_root_address(Authority),
    true = is_binary(Name) andalso byte_size(Name) >= 1 andalso byte_size(Name) =< 64,
    true = is_binary(Policy) andalso byte_size(Policy) >= 1 andalso byte_size(Policy) =< 128,
    true = lists:member(root_field(<<"root">>, Payload), [absent, Root]),
    Accepts = case root_field(<<"accepts">>, Payload) of
        absent -> [];
        <<>> -> [];
        List -> binary:split(List, <<",">>, [global])
    end,
    true = lists:all(fun(Peer) -> valid_root_address(Peer) andalso Peer =/= Ledger end, Accepts),
    true = length(lists:usort(Accepts)) =< ?MAX_FAST_LEDGERS,
    Ledgers = maps:get(<<"ledgers">>, Info, #{}),
    false = maps:is_key(Ledger, Ledgers),
    true = lists:all(fun(Row) ->
        maps:get(<<"name">>, Row, undefined) =/= Name
            orelse maps:get(<<"scheduler">>, Row, undefined) =:= Scheduler
    end, maps:values(Ledgers)),
    true = length([R || R <- maps:values(Ledgers),
        maps:get(<<"status">>, R, undefined) =/= <<"retired">>]) < ?MAX_FAST_LEDGERS,
    #{ Ledger := Spawn = #{ root := Root, module := Module, schedulers := Schedulers } } =
        maps:get(ledger_spawns, St, #{}),
    % The authority is the spawn's word, as the scheduler is: what its signed
    % `ledger-authority' names, or its scheduler when it names none.
    true = Authority =:= case maps:get(authority, Spawn, none) of
        none -> Scheduler;
        SpawnAuthority -> SpawnAuthority
    end,
    lists:member(hb_committer:uri(Scheduler), Schedulers).

%% @doc Every field of an operation, names normalised, is one of `Names' or
%% the certificate's own envelope.
only_fields(Payload, Names) ->
    lists:all(fun(K) -> lists:member(K, Names) end, maps:keys(committee_fields(Payload))).

root_delivery_stamps(Payload) ->
    [{N, V} || {K, V} <- maps:to_list(Payload),
        N <- [binary:replace(binary:replace(K, <<"-">>, <<>>, [global]),
            <<"_">>, <<>>, [global])],
        N =/= <<"from">>, byte_size(N) >= 4,
        binary:part(N, 0, 4) =:= <<"from">>].

%% @doc Real author signatures are checked against the local committee and
%% balances. Neither a caller's claimed committee nor another wallet's lane
%% signature can elicit an endorsement.
root_certificate_approval_test() ->
    [AuthorWallet, MemberWallet, LaneWallet] = [ar_wallet:new() || _ <- lists:seq(1, 3)],
    Address = fun(W) -> hb_util:human_id(ar_wallet:to_address(W)) end,
    Author = Address(AuthorWallet),
    Me = Address(MemberWallet),
    LaneAuthority = Address(LaneWallet),
    Root = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Lane = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{<<"priv-wallet">> => MemberWallet, <<"store">> => hb_test_utils:test_store()},
    {Secret, PublicKey} = BlsKey = blst_nif:keygen(<<42:256>>),
    Registered = <<"0x", (binary:encode_hex(PublicKey, lowercase))/binary>>,
    St = #{cfg => #{<<"pusd">> => Root}, opts => Opts, me => Me, keys => #{bls => BlsKey}},
    Info = #{<<"epoch">> => 7, <<"attestors">> => [#{<<"ao">> => Me, <<"bls">> => Registered}],
        <<"ledgers">> => #{Lane => #{<<"scheduler">> => LaneAuthority,
            <<"status">> => <<"active">>}}},
    State = #{<<"bridgeinfo">> => hb_json:encode(Info),
        <<"balances">> => hb_json:encode(#{Author => <<"100">>, Lane => <<"0">>}),
        <<"rootintents">> => <<"{}">>},
    View = {State, Opts},
    Payload = #{<<"certificate-version">> => <<"pusd-root/v1">>,
        <<"target">> => Root, <<"author">> => Author,
        <<"attestor-epoch">> => <<"7">>, <<"action">> => <<"Transfer">>,
        <<"root-sequence">> => <<"1">>, <<"recipient">> => Me,
        <<"quantity">> => <<"50">>},
    Sign = fun(P, W) -> hb_message:commit(P, #{<<"priv-wallet">> => W}, <<"ans104@1.0">>) end,
    Signed = Sign(Payload, AuthorWallet),
    % The answer is the BLS endorsement alone: the node's AO wallet signs
    % nothing a caller chose.
    {ok, Endorsed} = root_certificate_approval(Signed, View, St),
    ?assertEqual([<<"intent-id">>, <<"signature">>, <<"signer">>],
        lists:sort(maps:keys(Endorsed))),
    % A refusal names the check that refused.
    Refused = fun(Check) ->
        {error, <<"Root operation is not eligible for endorsement: ", Check/binary>>}
    end,
    % No inline encoding without an ANS-104 item; no stamped root actor.
    ?assertEqual(Refused(<<"bls endorsement">>), root_certificate_approval(
        hb_message:commit(Payload, #{<<"priv-wallet">> => AuthorWallet}), View, St)),
    ?assertEqual(Refused(<<"from-* delivery stamps">>), root_certificate_approval(
        Sign(Payload#{<<"from-process">> => Lane, <<"from-slot">> => <<"1">>}, AuthorWallet),
        View, St)),
    BalanceKey = hb_util:lowercase_key(<<"balance-", Author/binary>>),
    ?assertEqual(Refused(<<"amount exceeds the author's balance">>), root_certificate_approval(Signed,
        {State#{BalanceKey => <<"0">>}, Opts}, St)),
    FreshCredit = State#{<<"balances">> => <<"{}">>, BalanceKey => <<"100">>},
    ?assertMatch({ok, _}, root_certificate_approval(Signed, {FreshCredit, Opts}, St)),
    % pusd.lua folds balances into `balances-<n>' and leaves `balances' empty:
    % the holder's bucket is what the endorsement must read (2026-11-22, the
    % fresh root refused every Ledger-Enter reading 0 from `balances').
    BucketKey = <<"balances-", (integer_to_binary(fold_bucket(Author, 256)))/binary>>,
    Folded = maps:remove(BalanceKey, State#{<<"balances">> => <<"[]">>,
        BucketKey => hb_json:encode(#{Author => <<"100">>})}),
    ?assertMatch({ok, _}, root_certificate_approval(Signed, {Folded, Opts}, St)),
    ?assertMatch({error, _}, root_certificate_approval(Signed,
        {Folded#{BucketKey => <<"{}">>}, Opts}, St)),
    ?assertMatch({error, _}, root_certificate_approval(
        Signed#{<<"quantity">> => <<"90">>}, View, St)),
    ?assertMatch({error, _}, root_certificate_approval(
        Sign(Payload#{<<"quantity">> => <<"101">>}, AuthorWallet), View, St)),
    ?assertEqual(Refused(<<"attestor-epoch">>), root_certificate_approval(
        Sign(Payload#{<<"attestor-epoch">> => <<"6">>}, AuthorWallet), View, St)),
    ?assertEqual(Refused(<<"root-sequence">>), root_certificate_approval(
        Sign(Payload#{<<"root-sequence">> => <<"2">>}, AuthorWallet), View, St)),
    ?assertEqual(Refused(<<"no signature by the author">>), root_certificate_approval(
        Sign(Payload, LaneWallet), View, St)),
    Foreign = {State#{<<"bridgeinfo">> => hb_json:encode(
        Info#{<<"attestors">> => [#{<<"ao">> => Author}]})}, Opts},
    ?assertEqual(Refused(<<"this node is not in the attestor set">>),
        root_certificate_approval(Signed, Foreign, St)),
    Release = (maps:without([<<"quantity">>, <<"recipient">>], Payload))#{
        <<"action">> => <<"Ledger-Release">>, <<"author">> => LaneAuthority,
        <<"ledger">> => Lane, <<"moves">> => <<"3:", Me/binary, ":500,9:", Author/binary, ":1">>},
    ?assertMatch({ok, _}, root_certificate_approval(Sign(Release, LaneWallet), View, St)),
    lists:foreach(fun(Moves) ->
        ?assertMatch({error, _}, root_certificate_approval(
            Sign(Release#{<<"moves">> => Moves}, LaneWallet), View, St))
    end, [<<>>, <<"3:", Me/binary, ":5,3:", Author/binary, ":1">>,
        <<"9:", Me/binary, ":5,3:", Author/binary, ":1">>,
        <<"3:", Me/binary, ":05">>, <<"3:", Me/binary, ":0">>, <<"03:", Me/binary, ":5">>,
        <<"3:short:5">>, <<"3:", Me/binary, ":5,">>, <<"3:", Me/binary>>]),
    ?assertEqual(Refused(<<"author is not the lane authority">>), root_certificate_approval(
        Sign(Release#{<<"author">> => Author}, AuthorWallet), View, St)),
    ?assertEqual(Refused(<<"ledger is not registered">>), root_certificate_approval(
        Sign(Release#{<<"ledger">> => Author}, LaneWallet), View, St)),
    Retired = {State#{<<"bridgeinfo">> => hb_json:encode(Info#{<<"ledgers">> => #{Lane =>
        #{<<"scheduler">> => LaneAuthority, <<"status">> => <<"retired">>}}})}, Opts},
    ?assertEqual(Refused(<<"lane is not live">>),
        root_certificate_approval(Sign(Release, LaneWallet), Retired, St)),
    InlineView = View,
    InlineSt = St,
    WalletItem = hb_message:commit(Payload, #{<<"priv-wallet">> => AuthorWallet}, <<"ans104@1.0">>),
    {ok, #{<<"signature">> := Proof, <<"intent-id">> := IntentID}} =
        root_certificate_approval(WalletItem, InlineView, InlineSt),
    {ok, ProofBytes} = hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
        #{<<"path">> => <<"domain">>, <<"root">> => Root, <<"epoch">> => 7,
            <<"intent-id">> => IntentID}, Opts),
    ?assert(blst_nif:fast_aggregate_verify([PublicKey], ProofBytes, hb_util:decode(Proof), lib_bridge_bls:dst())),
    _ = Secret,
    % A node whose own key is not the one the set registered endorses nothing:
    % after a rotation it cannot sign for a key it no longer holds.
    ?assertEqual(Refused(<<"bls endorsement">>), root_certificate_approval(WalletItem, InlineView,
        InlineSt#{keys => #{bls => blst_nif:keygen(<<43:256>>)}})),
    % Still a 400-class refusal, and only ever a refusal: a request that is not
    % even a message is refused, never endorsed.
    ?assertMatch({error, <<"Root operation is not eligible for endorsement", _/binary>>},
        root_certificate_approval(#{}, View, St)).

%% @doc A committee certificate is endorsed only on this member's own evidence,
%% authored by a member, spelled as the authoring node emits it. Each action:
%% the exact evidence endorses; any field it did not see does not.
committee_certificate_approval_test() ->
    [MeWallet, PeerWallet, StrangerWallet] = [ar_wallet:new() || _ <- lists:seq(1, 3)],
    Address = fun(W) -> hb_util:human_id(ar_wallet:to_address(W)) end,
    Me = Address(MeWallet), Peer = Address(PeerWallet), Stranger = Address(StrangerWallet),
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    Root = Id(), Lane = Id(), Lane2 = Id(), Holder = Id(),
    Opts = #{<<"priv-wallet">> => MeWallet, <<"store">> => hb_test_utils:test_store()},
    Seed = <<42:256>>,
    Hex = fun(B) -> <<"0x", (binary:encode_hex(B, lowercase))/binary>> end,
    PeerBase = <<7:256>>,
    Token = <<"0x2222222222222222222222222222222222222222">>,
    To = <<"0x3333333333333333333333333333333333333333">>,
    MyBls = blst_nif:keygen(Seed),
    Members = [#{<<"ao">> => Me, <<"bls">> => Hex(element(2, MyBls)),
            <<"base">> => dev_bridge_attestor_sign:base_address(<<8:256>>)},
        #{<<"ao">> => Peer, <<"bls">> => Hex(element(2, blst_nif:keygen(<<9:256>>))),
            <<"base">> => dev_bridge_attestor_sign:base_address(PeerBase)}],
    Info = #{<<"epoch">> => 7, <<"namespace">> => 3, <<"attestors">> => Members,
        <<"ledgers">> => #{Lane => #{<<"status">> => <<"active">>, <<"authority">> => Peer},
            Lane2 => #{<<"status">> => <<"active">>, <<"authority">> => Me, <<"accepts">> => [Lane]}},
        <<"processed">> => #{<<"base">> => #{<<"floor">> => 2, <<"above">> => []}}},
    W = #{<<"id">> => <<"5">>, <<"chain">> => <<"base">>, <<"status">> => <<"pending">>,
        <<"token">> => Token, <<"to">> => To, <<"amount">> => <<"100">>, <<"sigs">> => #{}},
    State = #{<<"bridgeinfo">> => hb_json:encode(Info), <<"rootintents">> => <<"{}">>,
        <<"withdrawals">> => hb_json:encode([W])},
    LaneState = #{
        <<"laneexits">> => hb_json:encode([#{<<"id">> => <<"4">>, <<"status">> => <<"pending">>,
            <<"account">> => Holder, <<"chain">> => <<"base">>, <<"token">> => Token, <<"to">> => To,
            <<"quantity">> => <<"2000000">>}]),
        <<"lanemoves">> => hb_json:encode([#{<<"id">> => <<"9">>, <<"status">> => <<"pending">>,
            <<"source">> => Lane, <<"destination">> => Lane2, <<"account">> => Holder,
            <<"quantity">> => <<"30">>}])},
    Cfg = #{<<"pusd">> => Root, <<"base">> => #{<<"chain-id">> => 8453,
        <<"contract">> => <<"0x1111111111111111111111111111111111111111">>}},
    St0 = #{cfg => Cfg, opts => Opts, me => Me, keys => #{bls => MyBls, base => <<8:256>>},
        deposits => #{<<"base:3">> => #{kind => deposit, chain => <<"base">>, nonce => 3,
            token => Token, recipient => Holder, amount => <<"500">>}},
        namespace => 3, index => 0, sent => #{},
        skipped => #{}, committee => []},
    View = {State, Opts},
    % This member's own plans, from the real planners: what it endorses.
    LaneRows = fun(K) -> key(K, {LaneState, Opts}) end,
    Own = [{K, T} || {root, K, T} <- exit_plans(Lane, LaneRows(<<"laneexits">>), [])
        ++ move_root_plans(7, Lane, LaneRows(<<"lanemoves">>), [], #{Lane => #{}, Lane2 => #{}})],
    St1 = attest_deposits(Info, St0),
    St = St1#{committee => maps:get(committee, St1) ++ Own},
    Base = #{<<"certificate-version">> => <<"pusd-root/v1">>, <<"target">> => Root,
        <<"author">> => Peer, <<"attestor-epoch">> => <<"7">>},
    Sign = fun(P, Wallet) -> hb_message:commit(P, #{<<"priv-wallet">> => Wallet}, <<"ans104@1.0">>) end,
    Approve = fun(P) -> root_certificate_approval(Sign(P, PeerWallet), View, St) end,
    Refused = fun(P) -> ?assertMatch({error, _}, Approve(P), P) end,
    Mint = Base#{<<"action">> => <<"Bridge-Mint">>, <<"chain">> => <<"base">>,
        <<"deposit-id">> => <<"base:3">>, <<"token">> => Token, <<"recipient">> => Holder,
        <<"quantity">> => <<"500">>},
    ?assertMatch({ok, #{<<"signer">> := Me}}, Approve(Mint)),
    % Spelled as the JS relay emits it, the same record endorses.
    ?assertMatch({ok, _}, Approve(maps:remove(<<"deposit-id">>, Mint#{<<"depositid">> => <<"base:3">>}))),
    lists:foreach(Refused, [Mint#{<<"quantity">> => <<"501">>}, Mint#{<<"recipient">> => Lane},
        Mint#{<<"deposit-id">> => <<"base:03">>}, Mint#{<<"deposit-id">> => <<"base:4">>},
        Mint#{<<"ledger">> => Lane}, Mint#{<<"token">> => string:uppercase(Token)},
        Mint#{<<"root-sequence">> => <<"1">>}]),
    ?assertMatch({error, _}, root_certificate_approval(Sign(Mint#{<<"author">> => Stranger},
        StrangerWallet), View, St)),
    MintedInfo = Info#{<<"processed">> => #{<<"base">> => #{<<"floor">> => 3}}},
    ?assertEqual([], [P || {<<"mint:", _/binary>>, _} = P <- maps:get(committee,
        attest_deposits(MintedInfo, St0))], "a minted deposit is no plan, so no endorsement"),
    Exit = Base#{<<"action">> => <<"Ledger-Exit">>, <<"ledger">> => Lane, <<"exit-id">> => <<"4">>,
        <<"account">> => Holder, <<"chain">> => <<"base">>, <<"token">> => Token,
        <<"recipient">> => To, <<"quantity">> => <<"2000000">>},
    ?assertMatch({ok, _}, Approve(Exit)),
    lists:foreach(Refused, [Exit#{<<"quantity">> => <<"2000001">>}, Exit#{<<"exit-id">> => <<"5">>},
        Exit#{<<"recipient">> => Token}, Exit#{<<"ledger">> => Lane2}]),
    % A move out of a lane is its operator's word: endorsed when the source
    % lane's authority (Peer) authored it, between registered ledgers, with no
    % replica of the lane and no plan of this member's own.
    Move = Base#{<<"action">> => <<"Ledger-Move-Root">>, <<"source">> => Lane,
        <<"destination">> => Lane2, <<"move-id">> => <<"19">>, <<"account">> => Holder,
        <<"quantity">> => <<"31">>, <<"move-at">> => <<"1796006000000">>},
    ?assertMatch({ok, _}, root_certificate_approval(Sign(Move, PeerWallet), View,
        St#{committee => []})),
    lists:foreach(Refused, [Move#{<<"destination">> => Root}, Move#{<<"destination">> => Lane},
        Move#{<<"source">> => Lane2, <<"destination">> => Lane},
        Move#{<<"move-id">> => <<"x">>}, Move#{<<"quantity">> => <<"0">>},
        Move#{<<"account">> => <<"short">>}, Move#{<<"ledger">> => Lane}]),
    % Only the source's own operator speaks for it: Lane2's authority is Me.
    Refused(Move#{<<"source">> => Lane2, <<"destination">> => Lane2}),
    ?assertMatch({error, _}, root_certificate_approval(Sign(Move#{<<"author">> => Me}, MeWallet),
        View, St)),
    % A destination that does not accept the source, or is not active, is the
    % root's to refuse (settled REJECTED, so the lane refunds): still endorsed,
    % or the move would stay locked with no decision ever reaching the root.
    Closed = Info#{<<"ledgers">> => #{Lane => #{<<"status">> => <<"active">>, <<"authority">> => Peer},
        Lane2 => #{<<"status">> => <<"draining">>, <<"authority">> => Me}}},
    ?assertMatch({ok, _}, root_certificate_approval(Sign(Move, PeerWallet),
        {State#{<<"bridgeinfo">> => hb_json:encode(Closed)}, Opts}, St#{committee => []})),
    _ = {PeerBase, W},
    % A proposal is endorsed only once this node's operator approved it.
    Proposal = #{<<"id">> => 12, <<"status">> => <<"open">>, <<"approvals">> => #{Peer => true}},
    Apply = Base#{<<"action">> => <<"Attestor-Apply">>, <<"proposal-id">> => <<"12">>},
    ?assertEqual([], [P || {<<"apply:", _/binary>>, _} = P <- maps:get(committee,
        apply_proposals(Info#{<<"proposals">> => [Proposal]}, St0))]),
    Refused(Apply),
    Approved = apply_proposals(Info#{<<"proposals">> => [Proposal#{<<"approvals">> => #{Me => true}}]}, St0),
    ?assertMatch({ok, _}, root_certificate_approval(Sign(Apply, PeerWallet), View,
        St#{committee => maps:get(committee, Approved)})).

%% @doc A ledger registers itself (author: the scheduler it names) and names
%% its own peers (author: its registered scheduler). Endorsed only on this
%% node's own reading of the ledger's spawn and of the verified root.
ledger_registration_approval_test() ->
    [MeWallet, SchedWallet, PeerWallet, StrangerWallet] = [ar_wallet:new() || _ <- lists:seq(1, 4)],
    Address = fun(W) -> hb_util:human_id(ar_wallet:to_address(W)) end,
    Me = Address(MeWallet), Sched = Address(SchedWallet),
    PeerSched = Address(PeerWallet), Stranger = Address(StrangerWallet),
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    Root = Id(), L1 = Id(), L2 = Id(), Module = Id(),
    Opts = #{<<"priv-wallet">> => MeWallet, <<"store">> => hb_test_utils:test_store()},
    BlsKey = blst_nif:keygen(<<42:256>>),
    Registered = <<"0x", (binary:encode_hex(element(2, BlsKey), lowercase))/binary>>,
    L1Row = #{<<"name">> => <<"1">>, <<"scheduler">> => PeerSched, <<"status">> => <<"active">>,
        <<"accepts">> => []},
    Info = #{<<"epoch">> => 7, <<"attestors">> => [#{<<"ao">> => Me, <<"bls">> => Registered}],
        <<"ledgers">> => #{L1 => L1Row}},
    ViewOf = fun(I, Intents) -> {#{<<"bridgeinfo">> => hb_json:encode(I),
        <<"balances">> => <<"{}">>, <<"rootintents">> => hb_json:encode(Intents)}, Opts} end,
    View = ViewOf(Info, #{}),
    Spawn = #{root => Root, module => Module, schedulers => [hb_committer:uri(Sched)]},
    St = #{cfg => #{<<"pusd">> => Root}, opts => Opts, me => Me, keys => #{bls => BlsKey},
        ledger_spawns => #{L2 => Spawn}},
    Sign = fun(P, W) -> hb_message:commit(P, #{<<"priv-wallet">> => W}, <<"ans104@1.0">>) end,
    Base = #{<<"certificate-version">> => <<"pusd-root/v1">>, <<"target">> => Root,
        <<"attestor-epoch">> => <<"7">>},
    % Spelled as pusd-carriers.mjs registerLedgerOperation emits it.
    Register = Base#{<<"author">> => Sched, <<"action">> => <<"Ledger-Register">>,
        <<"ledger">> => L2, <<"name">> => <<"2">>, <<"module">> => Module,
        <<"ledger-scheduler">> => Sched, <<"scheduler-policy">> => <<"scheduler@1.0">>,
        <<"accepts">> => L1, <<"root-sequence">> => <<"1">>},
    Approve = fun(P, W, V, S) -> root_certificate_approval(Sign(P, W), V, S) end,
    ?assertMatch({ok, #{<<"signer">> := Me}}, Approve(Register, SchedWallet, View, St)),
    ?assertMatch({ok, _}, Approve(maps:remove(<<"accepts">>, Register), SchedWallet, View, St)),
    ?assertMatch({ok, _}, Approve(Register#{<<"root">> => Root}, SchedWallet, View, St)),
    RefusedReg = fun(P, W, V, S) -> ?assertMatch({error, _}, Approve(P, W, V, S), P) end,
    % Wrong author: a stranger, or a scheduler the payload does not name.
    RefusedReg(Register#{<<"author">> => Stranger}, StrangerWallet, View, St),
    RefusedReg(Register#{<<"author">> => Stranger, <<"ledger-scheduler">> => Stranger},
        StrangerWallet, View, St),
    RefusedReg(Register, StrangerWallet, View, St),
    % Not what the spawn says: unknown module, another root, another scheduler,
    % or no spawn this node could read at all.
    RefusedReg(Register#{<<"module">> => Id()}, SchedWallet, View, St),
    RefusedReg(Register, SchedWallet, View, St#{ledger_spawns => #{L2 => Spawn#{root => Id()}}}),
    RefusedReg(Register, SchedWallet, View,
        St#{ledger_spawns => #{L2 => Spawn#{schedulers => [hb_committer:uri(PeerSched)]}}}),
    RefusedReg(Register, SchedWallet, View, St#{ledger_spawns => #{}}),
    RefusedReg(Register, SchedWallet, View, maps:remove(ledger_spawns, St)),
    % Squatting: an id the root holds, under any scheduler or retired; a name
    % another scheduler holds.
    lists:foreach(fun(Row) ->
        RefusedReg(Register, SchedWallet, ViewOf(Info#{<<"ledgers">> => #{L1 => L1Row, L2 => Row}}, #{}), St)
    end, [L1Row#{<<"scheduler">> => Sched}, L1Row#{<<"scheduler">> => PeerSched},
        L1Row#{<<"scheduler">> => Sched, <<"status">> => <<"retired">>}]),
    RefusedReg(Register#{<<"name">> => <<"1">>}, SchedWallet, View, St),
    % Stamps, sequence, envelope and field bounds.
    RefusedReg(Register#{<<"from-process">> => L1, <<"from-slot">> => <<"1">>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"root-sequence">> => <<"2">>}, SchedWallet, View, St),
    RefusedReg(maps:remove(<<"root-sequence">>, Register), SchedWallet, View, St),
    RefusedReg(Register#{<<"attestor-epoch">> => <<"6">>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"root">> => Id()}, SchedWallet, View, St),
    RefusedReg(Register#{<<"status">> => <<"active">>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"accepts">> => <<L1/binary, ",", L2/binary>>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"accepts">> => <<L1/binary, ",">>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"name">> => binary:copy(<<"x">>, 65)}, SchedWallet, View, St),
    RefusedReg(Register#{<<"scheduler-policy">> => <<>>}, SchedWallet, View, St),
    % A ledger its node's Ed25519 key schedules: its spawn names the node's RSA
    % wallet as `ledger-authority', its registration names both, and the
    % authority signs. Its scheduler is no author at the root.
    [EdWallet, AuthWallet] = [ar_wallet:new(), ar_wallet:new()],
    EdSched = Address(EdWallet), Auth = Address(AuthWallet),
    SplitSpawn = Spawn#{schedulers => [hb_committer:uri(EdSched)], authority => Auth},
    SplitSt = St#{ledger_spawns => #{L2 => SplitSpawn}},
    Split = Register#{<<"author">> => Auth, <<"ledger-scheduler">> => EdSched,
        <<"ledger-authority">> => Auth},
    ?assertMatch({ok, _}, Approve(Split, AuthWallet, View, SplitSt)),
    RefusedReg(Split#{<<"author">> => EdSched}, EdWallet, View, SplitSt),
    RefusedReg(Split, AuthWallet, View, St#{ledger_spawns => #{L2 => SplitSpawn#{authority => Stranger}}}),
    RefusedReg(Split, AuthWallet, View, St#{ledger_spawns => #{L2 => maps:remove(authority, SplitSpawn)}}),
    RefusedReg(Split#{<<"author">> => Stranger, <<"ledger-authority">> => Stranger},
        StrangerWallet, View, SplitSt),
    % Its next sequence after the registration landed.
    ?assertMatch({ok, _}, Approve(Register#{<<"root-sequence">> => <<"2">>}, SchedWallet,
        ViewOf(Info, #{L2 => #{<<"sequence">> => 1}}), St)),
    % Ledger-Accepts: L2, registered under Sched, opts in to L1.
    L2Row = #{<<"name">> => <<"2">>, <<"scheduler">> => Sched, <<"status">> => <<"active">>,
        <<"accepts">> => []},
    Both = fun(Row2) -> Info#{<<"ledgers">> => #{L1 => L1Row, L2 => Row2}} end,
    AView = fun(Row2) -> ViewOf(Both(Row2), #{L2 => #{<<"sequence">> => 1}}) end,
    Accept = Base#{<<"author">> => Sched, <<"action">> => <<"Ledger-Accepts">>, <<"ledger">> => L2,
        <<"op">> => <<"add">>, <<"peer">> => L1, <<"root-sequence">> => <<"2">>},
    NoSpawn = maps:remove(ledger_spawns, St),
    ?assertMatch({ok, _}, Approve(Accept, SchedWallet, AView(L2Row), NoSpawn)),
    ?assertMatch({ok, _}, Approve(Accept#{<<"op">> => <<"remove">>}, SchedWallet,
        AView(L2Row#{<<"accepts">> => [L1]}), NoSpawn)),
    ?assertMatch({ok, _}, Approve(Accept, SchedWallet, AView(L2Row#{<<"status">> => <<"draining">>}), NoSpawn)),
    RefusedAcc = fun(P, W, V) -> ?assertMatch({error, _}, Approve(P, W, V, NoSpawn), P) end,
    % Only the lane's registered scheduler, of a live lane.
    RefusedAcc(Accept#{<<"author">> => PeerSched}, PeerWallet, AView(L2Row)),
    RefusedAcc(Accept, StrangerWallet, AView(L2Row)),
    RefusedAcc(Accept, SchedWallet, AView(L2Row#{<<"status">> => <<"disabled">>})),
    RefusedAcc(Accept, SchedWallet, AView(L2Row#{<<"status">> => <<"retired">>})),
    RefusedAcc(Accept, SchedWallet, ViewOf(Info, #{L2 => #{<<"sequence">> => 1}})),
    % The peer: registered, unretired, another ledger, not yet accepted.
    RefusedAcc(Accept#{<<"peer">> => Id()}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"peer">> => L2}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept, SchedWallet, ViewOf((Both(L2Row))#{<<"ledgers">> => #{L2 => L2Row,
        L1 => L1Row#{<<"status">> => <<"retired">>}}}, #{L2 => #{<<"sequence">> => 1}})),
    RefusedAcc(Accept, SchedWallet, AView(L2Row#{<<"accepts">> => [L1]})),
    RefusedAcc(Accept#{<<"op">> => <<"remove">>}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"op">> => <<"replace">>}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"from-process">> => L1, <<"from-slot">> => <<"1">>}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"root-sequence">> => <<"1">>}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"quantity">> => <<"1">>}, SchedWallet, AView(L2Row)),
    % A split lane: its registered authority opts in for it; its scheduler cannot.
    SplitRow = L2Row#{<<"scheduler">> => EdSched, <<"authority">> => Auth},
    ?assertMatch({ok, _}, Approve(Accept#{<<"author">> => Auth}, AuthWallet, AView(SplitRow), NoSpawn)),
    RefusedAcc(Accept#{<<"author">> => EdSched}, EdWallet, AView(SplitRow)),
    % A row with no authority is its scheduler's, as before.
    ?assertMatch({ok, _}, Approve(Accept, SchedWallet, AView(L2Row#{<<"authority">> => <<>>}), NoSpawn)).

%% @doc The spawn evidence is read from the ledger's own signed spawn, for a
%% configured ledger only (its config key lowercased, as node config arrives),
%% and only for a registration whose author is the scheduler it names.
ledger_spawns_test() ->
    [OwnerWallet, SchedWallet] = [ar_wallet:new(), ar_wallet:new()],
    Sched = hb_util:human_id(ar_wallet:to_address(SchedWallet)),
    Root = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Module = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Store = hb_test_utils:test_store(),
    Opts0 = #{<<"priv-wallet">> => OwnerWallet, <<"store">> => Store},
    Proc = hb_message:commit(#{<<"type">> => <<"Process">>, <<"scheduler">> => Sched,
        <<"root-token">> => Root, <<"module-commitment">> => Module,
        <<"pusd-kind">> => <<"fast-ledger">>}, Opts0, <<"ans104@1.0">>),
    {ok, _} = hb_cache:write(Proc, Opts0),
    Ledger = hb_message:id(Proc, all, Opts0),
    Opts = Opts0#{<<"bridge">> => #{<<"pusd">> => Root, <<"scheduler-url">> => <<"http://127.0.0.1:1">>,
        <<"fast-ledgers">> => #{hb_util:to_lower(Ledger) => #{<<"node">> => <<"http://127.0.0.1:1">>}}}},
    Sign = fun(P, W) -> hb_message:commit(P, #{<<"priv-wallet">> => W}, <<"ans104@1.0">>) end,
    Register = #{<<"author">> => Sched, <<"action">> => <<"Ledger-Register">>, <<"ledger">> => Ledger,
        <<"ledger-scheduler">> => Sched},
    ?assertEqual(#{Ledger => #{root => Root, module => Module, schedulers => [hb_committer:uri(Sched)],
            authority => none}},
        ledger_spawns(Sign(Register, SchedWallet), Opts)),
    % A spawn that names its `ledger-authority' (an Ed25519-scheduled ledger):
    % read from the signed spawn, and only that authority may register it.
    AuthWallet = ar_wallet:new(),
    Auth = hb_util:human_id(ar_wallet:to_address(AuthWallet)),
    Split = hb_message:commit(#{<<"type">> => <<"Process">>, <<"scheduler">> => Sched,
        <<"root-token">> => Root, <<"module-commitment">> => Module, <<"ledger-authority">> => Auth,
        <<"pusd-kind">> => <<"fast-ledger">>}, Opts0, <<"ans104@1.0">>),
    {ok, _} = hb_cache:write(Split, Opts0),
    SplitLedger = hb_message:id(Split, all, Opts0),
    SplitOpts = Opts#{<<"bridge">> => #{<<"pusd">> => Root, <<"scheduler-url">> => <<"http://127.0.0.1:1">>,
        <<"fast-ledgers">> => #{hb_util:to_lower(SplitLedger) => #{<<"node">> => <<"http://127.0.0.1:1">>}}}},
    SplitRegister = #{<<"author">> => Auth, <<"action">> => <<"Ledger-Register">>, <<"ledger">> => SplitLedger,
        <<"ledger-scheduler">> => Sched, <<"ledger-authority">> => Auth},
    ?assertEqual(#{SplitLedger => #{root => Root, module => Module, schedulers => [hb_committer:uri(Sched)],
            authority => Auth}},
        ledger_spawns(Sign(SplitRegister, AuthWallet), SplitOpts)),
    ?assertEqual(#{}, ledger_spawns(Sign(SplitRegister#{<<"author">> => Sched}, SchedWallet), SplitOpts)),
    ?assertEqual(#{}, ledger_spawns(Sign(Register#{<<"author">> => Root}, SchedWallet), Opts)),
    ?assertEqual(#{}, ledger_spawns(Sign(Register#{<<"action">> => <<"Ledger-Accepts">>}, SchedWallet), Opts)),
    ?assertEqual(#{}, ledger_spawns(Sign(Register, SchedWallet),
        Opts#{<<"bridge">> => #{<<"pusd">> => Root, <<"fast-ledgers">> => #{}}})),
    Unknown = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertEqual(#{}, ledger_spawns(Sign(Register#{<<"ledger">> => Unknown}, SchedWallet),
        Opts#{<<"bridge">> => #{<<"pusd">> => Root, <<"scheduler-url">> => <<"http://127.0.0.1:1">>,
            <<"fast-ledgers">> => #{Unknown => #{<<"node">> => <<"http://127.0.0.1:1">>}}}})).

root_endorse_endpoint_test_() ->
    {timeout, 120, fun root_endorse_endpoint/0}.

%% @doc The public device endpoint obtains state from a real independently
%% replayed process. A claimed balance supplied in the request is irrelevant.
root_endorse_endpoint() ->
    hb:init(),
    Opts = (ao_test_opts())#{<<"scheduler-publish-remote">> => false,
        <<"scheduling-mode">> => local_confirmation},
    Me = hb_util:human_id(ar_wallet:to_address(maps:get(<<"priv-wallet">>, Opts))),
    AuthorWallet = ar_wallet:new(),
    Author = hb_util:human_id(ar_wallet:to_address(AuthorWallet)),
    Dir = <<"/tmp/root-endorsement-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>>,
    ok = file:make_dir(Dir),
    NodeKeys = load_keys(<<Dir/binary, "/keys.json">>),
    {_, BlsPublic} = maps:get(bls, NodeKeys),
    Info = hb_json:encode(#{<<"epoch">> => 7,
        <<"attestors">> => [#{<<"ao">> => Me,
            <<"bls">> => <<"0x", (binary:encode_hex(BlsPublic, lowercase))/binary>>}], <<"ledgers">> => #{}}),
    Balances = hb_json:encode(#{Author => <<"100">>, Me => <<"100">>}),
    Script = <<"function compute(base, req) base.bridgeinfo = '", Info/binary,
        "'; base.balances = '", Balances/binary,
        "'; base.rootintents = '{}'; return base end">>,
    Process = hb_message:commit(#{<<"device">> => <<"process@1.0">>,
        <<"execution-device">> => <<"lua@5.3a">>,
        <<"scheduler-device">> => <<"scheduler@1.0">>,
        <<"scheduler-location">> => Me, <<"authority">> => [Me],
        <<"module">> => #{<<"content-type">> => <<"application/lua">>,
            <<"body">> => Script}}, Opts),
    {ok, _} = hb_cache:write(Process, Opts),
    Root = hb_message:id(Process, all, Opts),
    Node = hb_http_server:start_node(Opts),
    Cfg = (ao_test_cfg(Root, Dir))#{<<"scheduler-url">> => url(Node),
        <<"replica-dir">> => <<Dir/binary, "/replica">>},
    St = initial_state(Cfg, Opts),
    schedule_as(AuthorWallet, #{<<"action">> => <<"Ping">>}, Root, Opts),
    Loop = spawn(fun() -> loop(St) end),
    hb_name:register(?NAME, Loop),
    try
        Payload = #{<<"certificate-version">> => <<"pusd-root/v1">>,
            <<"target">> => Root, <<"author">> => Author,
            <<"attestor-epoch">> => <<"7">>, <<"action">> => <<"Transfer">>,
            <<"root-sequence">> => <<"1">>, <<"recipient">> => Me,
            <<"quantity">> => <<"50">>},
        Run = fun(P) ->
            Signed = hb_message:commit(P, #{<<"priv-wallet">> => AuthorWallet}, <<"ans104@1.0">>),
            hb_ao:resolve(#{<<"device">> => <<"bridge-attestor@1.0">>},
                #{<<"path">> => <<"root-endorse">>, <<"certificate">> => Signed,
                    <<"balances">> => #{Author => <<"1000000">>}}, Opts)
        end,
        % Before a pass has verified the root, a request cannot move the
        % replica: it is refused, and nothing was replayed.
        ?assertEqual({error, <<"Verified root state is not available">>}, Run(Payload)),
        ?assertNot(filelib:is_dir(<<Dir/binary, "/replica">>)),
        Loop ! pass,
        hb_util:wait_until(fun() ->
            case catch ets:lookup(served_table(1), endorse) of
                [{endorse, _}] -> true;
                _ -> false
            end
        end, 60000),
        % The JSON answer resolves to the proof alone: no AO-wallet certificate.
        % Packaged, the answer stays the JSON body; loose, it resolves to a map.
        Endorsement = case Run(Payload) of
            {ok, #{<<"body">> := JSON}} -> hb_json:decode(JSON);
            {ok, Map} -> Map
        end,
        ?assertMatch(#{<<"signature">> := _, <<"intent-id">> := _}, Endorsement),
        ?assertNot(maps:is_key(<<"certificate">>, Endorsement)),
        ?assertMatch({error, _}, Run(Payload#{<<"quantity">> => <<"101">>})),
        WalletItem = hb_message:commit(Payload,
            #{<<"priv-wallet">> => AuthorWallet}, <<"ans104@1.0">>),
        Item = hb_message:convert(WalletItem, <<"ans104@1.0">>, Opts),
        Bytes = ar_bundles:serialize(Item),
        Endpoint = binary_to_list(<<(url(Node))/binary, "/~bridge-attestor@1.0/root-endorse">>),
        {ok, {{_, 200, _}, _, ResponseBody}} = httpc:request(post,
            {Endpoint, [{"accept", "application/json"}], "application/ans104", Bytes},
            [{timeout, 60000}], [{body_format, binary}]),
        HTTPProof = maps:with([<<"signer">>, <<"intent-id">>, <<"signature">>],
            hb_json:decode(ResponseBody)),
        IntentID = hb_util:human_id(Item#tx.id),
        ?assertEqual(IntentID, maps:get(<<"intent-id">>, HTTPProof)),
        {ok, Domain} = hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
            #{<<"path">> => <<"domain">>, <<"root">> => Root, <<"epoch">> => 7,
                <<"intent-id">> => IntentID}, Opts),
        ?assert(blst_nif:fast_aggregate_verify([BlsPublic], Domain,
            hb_util:decode(maps:get(<<"signature">>, HTTPProof)), lib_bridge_bls:dst())),
        CodecProof = fetch_root_proof(url(Node), WalletItem, Opts),
        ?assertEqual(HTTPProof, CodecProof),
        Committee = [#{<<"ao">> => Me,
            <<"bls">> => <<"0x", (binary:encode_hex(BlsPublic, lowercase))/binary>>}],
        ?assertMatch({ok, #{<<"tags">> := _}},
            collect_root_carrier(Root, 7, Committee, WalletItem, St)),
        JournalFile = <<Dir/binary, "/public-root-journal">>,
        PublicState = #{intent => WalletItem},
        save_root_publication(JournalFile, PublicState),
        {ok, JournalBytes} = file:read_file(JournalFile),
        ?assertEqual(PublicState, binary_to_term(JournalBytes, [safe])),
        root_publisher_retry_check(Root, St, hb_json:decode(Info), Opts)
    after
        stop_and_wait(Loop),
        hb_name:unregister(?NAME)
    end,
    % Each loop serves its own status, so these run with no other loop alive.
    root_publisher_lifecycle_check(St).

stop_and_wait(Pid) ->
    Monitor = erlang:monitor(process, Pid),
    exit(Pid, shutdown),
    receive {'DOWN', Monitor, process, Pid, _} -> ok after 2000 -> error(loop_outlived_stop) end.

%% @doc Exercise the actual signed carrier and HTTP submission without paying
%% for an L1 transaction. The gateway fixture rejects its first POST; a fresh
%% worker state must reuse the durable carrier without requesting a new price,
%% anchor, or endorsement after that uncertain/failed broadcast.
root_publisher_retry_check(Root, St, Info, Opts) ->
    Counter = atomics:new(1, []),
    StateFile = maps:get(<<"state-file">>, maps:get(cfg, St)),
    Journal = <<StateFile/binary, ".root-", (hb_util:human_id(crypto:hash(sha256,
        <<Root/binary, "retry-check">>)))/binary>>,
    {Gateway, GatewayOpts} = hb_mock_server:start_arweave_gateway(#{
        price => {200, <<"1">>},
        tx_anchor => {200, hb_util:human_id(<<7:256>>)},
        tx => fun(Req) ->
            {ok, SavedBytes} = file:read_file(Journal),
            #{carrier := SavedCarrier} = binary_to_term(SavedBytes, [safe]),
            Posted = ar_tx:json_struct_to_tx(hb_json:decode(maps:get(<<"body">>, Req))),
            ?assertEqual(SavedCarrier#tx.id, Posted#tx.id),
            ?assertEqual(SavedCarrier#tx.signature, Posted#tx.signature),
            ?assert(ar_tx:verify(Posted)),
            case atomics:add_get(Counter, 1, 1) of
                1 -> {429, <<"Retry later">>};
                _ -> {200, <<"OK">>}
            end
        end}),
    PublisherOpts = maps:merge(Opts, GatewayOpts),
    Publisher = St#{opts := PublisherOpts, root_certificate_info => Info},
    Tags = #{<<"action">> => <<"Transfer">>, <<"recipient">> => Root,
        <<"quantity">> => <<"50">>, <<"rootsequence">> => <<"1">>},
    try
        ?assertMatch({error, _}, publish_root_certificate(<<"retry-check">>, Tags, Publisher)),
        [First] = hb_mock_server:get_requests(tx, 1, Gateway),
        Fresh = (initial_state(maps:get(cfg, St), PublisherOpts))#{root_certificate_info => Info},
        ?assertMatch({ok, _}, publish_root_certificate(<<"retry-check">>, Tags, Fresh)),
        [First, Second] = hb_mock_server:get_requests(tx, 2, Gateway),
        ?assertEqual(maps:get(<<"body">>, First), maps:get(<<"body">>, Second)),
        WireTX = ar_tx:json_struct_to_tx(hb_json:decode(maps:get(<<"body">>, Second))),
        WireTags = maps:from_list(WireTX#tx.tags),
        ?assertMatch({ok, _}, hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
            #{<<"path">> => <<"verify">>, <<"root">> => Root, <<"epoch">> => 7,
                <<"committee">> => maps:get(<<"attestors">>, Info),
                <<"intent-id">> => maps:get(<<"Intent-Id">>, WireTags),
                <<"operation">> => maps:get(<<"Root-Operation">>, WireTags),
                <<"authorization">> => maps:get(<<"Root-Authorization">>, WireTags),
                <<"endorsements">> => maps:get(<<"Root-Endorsements">>, WireTags)}, Opts)),
        ?assertEqual(1, length(hb_mock_server:get_requests(Gateway, price))),
        ?assertEqual(1, length(hb_mock_server:get_requests(Gateway, tx_anchor))),
        % The key names the root sequence: a later plan for it reposts the
        % journalled carrier rather than signing a competing one.
        ?assertMatch({ok, _}, publish_root_certificate(<<"retry-check">>,
            Tags#{<<"quantity">> => <<"51">>}, Fresh)),
        [_, _, Third] = hb_mock_server:get_requests(tx, 3, Gateway),
        ?assertEqual(maps:get(<<"body">>, First), maps:get(<<"body">>, Third))
    after hb_mock_server:stop(Gateway)
    end.

%% @doc A failed worker leaves a responsive attestor and a visible error; a
%% successful worker clears that error. Stopping the attestor stops its worker.
root_publisher_lifecycle_check(St) ->
    Parent = self(),
    Start = fun() ->
        Loop = spawn(fun() ->
            LoopPid = self(),
            {Worker, Monitor} = spawn_monitor(fun() ->
                watch_root_publisher_parent(LoopPid),
                receive
                    crash -> exit(test_worker_failure);
                    finish -> LoopPid ! {root_publication_done, self(), {ok, posted}}
                end
            end),
            Parent ! {publisher_ready, LoopPid, Worker},
            loop(St#{root_publication => {Worker, Monitor, <<"test-job">>},
                root_publication_error => <<"prior failure">>})
        end),
        receive {publisher_ready, Loop, Worker} ->
            hb_util:wait_until(fun() -> element(1, served(status)) =:= ok end, 2000),
            {Loop, Worker}
        after 1000 -> error(publisher_start_timeout)
        end
    end,
    % The served row is rewritten on every turn of the loop that owns it.
    Status = fun(_Pid) ->
        {ok, #{<<"body">> := JSON}} = status(#{}, #{}, #{}),
        hb_json:decode(JSON)
    end,
    lists:foreach(fun(Outcome) ->
        {Loop, Worker} = Start(),
        try
            Worker ! Outcome,
            hb_util:wait_until(fun() ->
                maps:get(<<"root-publication-running">>, Status(Loop)) =:= false
            end, 2000),
            Result = Status(Loop),
            ?assertEqual(false, maps:get(<<"root-publication-running">>, Result)),
            case Outcome of
                finish -> ?assertEqual(null, maps:get(<<"root-publication-error">>, Result));
                crash -> ?assertNotEqual(null, maps:get(<<"root-publication-error">>, Result))
            end
        after stop_and_wait(Loop)
        end
    end, [crash, finish]),
    {Loop, Worker} = Start(),
    Monitor = erlang:monitor(process, Worker),
    exit(Loop, shutdown),
    receive {'DOWN', Monitor, process, Worker, _} -> ok
    after 2000 -> error(publisher_outlived_attestor)
    end.

%% A failed pass: what `status' shows, and what is logged. Neither carries a
%% URL (RPC URLs hold API keys), a map (the node's options hold its wallet) or
%% a call's arguments: class, reason and module:function/arity:line only.
failure(C, R, T) ->
    Reason = scrub(R),
    Frames = [frame(F) || F <- T],
    Shown = iolist_to_binary(io_lib:format("~0p:~0p ~0p", [
        C, Reason, lists:sublist(Frames, 3)
    ])),
    {binary:part(Shown, 0, min(512, byte_size(Shown))),
        {pass_failed, C, Reason, Frames}}.

frame({M, F, A, Loc}) ->
    Arity = case A of N when is_integer(N) -> N; Args -> length(Args) end,
    {M, F, Arity, proplists:get_value(line, Loc)};
frame(_) -> unknown.

scrub(B) when is_binary(B) ->
    case binary:match(B, <<"://">>) of
        nomatch -> B;
        _ ->
            case catch uri_string:parse(B) of
                #{ host := H } when is_binary(H) -> <<"<url ", H/binary, ">">>;
                _ -> <<"<url>">>
            end
    end;
scrub(M) when is_map(M) -> {map, maps:size(M)};
scrub([H | T]) -> [scrub(H) | scrub(T)];
scrub(T) when is_tuple(T) -> list_to_tuple(scrub(tuple_to_list(T)));
scrub(X) -> X.

%% Fast while the last pass that found new work is recent, idle otherwise.
next_interval(Cfg, FastUntil, Now) when Now < FastUntil -> cfg_ms(Cfg, <<"fast-interval">>, 1000);
next_interval(Cfg, _FastUntil, _Now) -> cfg_ms(Cfg, <<"interval">>, 5000).

cfg_ms(Cfg, Key, Default) -> hb_util:int(maps:get(Key, Cfg, Default)).

%% A nudge brings the next idle pass forward, once: `nudge' is `ready' until
%% one does (`pending'), and a nudged pass that finds no new work leaves it
%% `spent' until a timed pass runs. While fast, passes are already as soon as
%% they can be, so a nudge has nothing to bring forward.
nudge_accept(Now, St = #{ nudge := ready, fast_until := FastUntil }) when Now >= FastUntil ->
    {ok, St#{ nudge := pending }};
nudge_accept(_Now, _St) -> ignore.

%% After a pass: only new work, or a replica the budget cut short, keeps (or
%% makes) the node fast.
pass_done(Now, St = #{ cfg := Cfg, nudge := Nudge }) ->
    Work = maps:get(found_work, St, false) orelse maps:get(replicas_behind, St, false),
    FastUntil = case Work of
        true -> Now + cfg_ms(Cfg, <<"fast-window">>, 120000);
        false -> maps:get(fast_until, St)
    end,
    St#{ fast_until := FastUntil, nudge := case {Nudge, Work} of
        {pending, false} -> spent;
        _ -> ready
    end }.

%% Everything a pass does, it does on `View': PUSD as this node computed it.
%% Replica catch-up gets `replica-budget-ms' (plus one slice per replica)
%% twice a pass: once for the root, and again for the lanes, counted from when
%% the lanes start. The chain scans in between never spend it: on 2026-11-18
%% they did, so the lanes got 25 slots a pass, and the budget was raised to
%% ten minutes, which made every pass ten minutes long, and its chain scan
%% and signatures were ten minutes old. A replica the budget cut short keeps the loop fast
%% (`replica_cut/2'), so a far-behind one catches up over many short passes.
pass(St0 = #{ cfg := Cfg }) ->
    St = replica_budget(St0#{ replicas_behind => false }),
    case view(maps:get(<<"pusd">>, Cfg), St) of
        {ok, View, Replica} ->
            St1 = (replica_behind(maps:get(stopped, Replica, null), St))#{
                replica => Replica, root_view => View },
            snapshot(St1),
            act(View, St1);
        {not_yet, Why} -> (replica_behind(Why, St))#{ last_error => Why,
            last_pass => os:system_time(millisecond) }
    end.

%% A fresh replica budget from now.
replica_budget(St = #{ cfg := Cfg }) ->
    St#{ replica_deadline => erlang:monotonic_time(millisecond)
        + cfg_ms(Cfg, <<"replica-budget-ms">>, 20000) }.

%% Was a replica cut short by this pass's budget, rather than stopped on a
%% slot it cannot verify or compute? Only the first should bring the next
%% pass forward: a replica that cannot advance would otherwise pass hot.
replica_cut(null, _St) -> false;
replica_cut(_Stopped, St) ->
    erlang:monotonic_time(millisecond) >= maps:get(replica_deadline, St, infinity).

act(View, St) ->
    Info = key(<<"bridgeinfo">>, View),
    case maps:get(<<"successor">>, Info, <<>>) of
        Succ when is_binary(Succ), byte_size(Succ) =:= 43 -> follow(Succ, Info, View, St);
        _ -> attest(Info, View, St)
    end.

attest(Info, View, St = #{ cfg := Cfg, me := Me }) ->
    Withdrawals = case key(<<"withdrawals">>, View) of L when is_list(L) -> L; _ -> [] end,
    LedgerDeposits = case key(<<"ledgerdeposits">>, View) of L1 when is_list(L1) -> L1; _ -> [] end,
    LedgerReceipts = case key(<<"ledgerexits">>, View) of L2 when is_list(L2) -> L2; _ -> [] end,
    MoveReceipts = case key(<<"ledgermoves">>, View) of L3 when is_list(L3) -> L3; _ -> [] end,
    Member = lists:any(fun(A) -> maps:get(<<"ao">>, A, <<>>) =:= Me end,
        maps:get(<<"attestors">>, Info, [])),
    case Member of
        false ->
            St#{ member => false, last_pass => os:system_time(millisecond) };
        true ->
            {Found, Cursors} = scan(Cfg, maps:get(cursors, St), maps:get(opts, St)),
            Ns = hb_util:int(maps:get(<<"namespace">>, Info, 0)),
            Index = length(lists:takewhile(fun(A) -> maps:get(<<"ao">>, A, <<>>) =/= Me end,
                maps:get(<<"attestors">>, Info))),
            St1 = remember(Found, St#{ cursors => Cursors, member => true, namespace => Ns,
                skipped => #{}, index => Index, committee => [], planned => [] }),
            % What was found is on disk before the cursors pass it.
            save_state(Cfg, St1),
            St2 = attest_deposits(Info, St1),
            Epoch = hb_util:int(maps:get(<<"epoch">>, Info)),
            St3 = apply_proposals(Info, St2),
            St4 = acknowledge(Withdrawals, chain_signatures(Info, Withdrawals, Epoch, St3)),
            St5 = relay_fast_ledgers(Info, LedgerDeposits, LedgerReceipts,
                MoveReceipts, Epoch, replica_budget(St4#{root_intents => root_intents(View),
                    root_certificate_info => Info})),
            St6 = seal_ledger_geneses(committee_certificate(Epoch,
                seal_root_genesis(key(<<"genesis">>, View), St5))),
            save_state(Cfg, St6),
            St7 = sweep_root_journals(found_work(Found, St, St6)),
            St7#{ last_pass => os:system_time(millisecond),
                last_error => maps:get(genesis_error, St7, null) }
    end.

%% @doc New work: a chain event, or something to sign or send (a chain
%% signature, a root certificate, a relayed message) that the last member
%% pass did not have. Only this keeps the node in fast mode.
found_work(Found, Before, After) ->
    Sigs = maps:get(chain_sigs, After, #{}),
    Work = lists:usort(maps:get(planned, After, []) ++
        [{Kind, Id} || Kind <- [withdrawal, proposal], Id <- maps:keys(maps:get(Kind, Sigs, #{}))]),
    New = Found =/= [] orelse Work -- maps:get(work, Before, []) =/= [],
    After#{ work => Work, found_work => New }.

%% @doc A root publication journal lives exactly as long as a pass plans its
%% key: a key the verified root no longer yields is decided (its carrier, or
%% a peer's, landed) or no longer this node's to publish, and its journal and
%% any half-written `.tmp' are deleted. Only a complete pass (nothing
%% skipped) is the whole plan; the publication in flight keeps its own.
sweep_root_journals(St = #{ cfg := Cfg, skipped := Skipped }) when map_size(Skipped) =:= 0 ->
    Root = maps:get(<<"pusd">>, Cfg),
    InFlight = case maps:get(root_publication, St, undefined) of
        {_, _, Key} -> [Key];
        undefined -> []
    end,
    Keep = [root_journal(Cfg, Root, K) || K <- InFlight ++ maps:get(planned, St, []), is_binary(K)],
    Prefix = <<(root_journal_prefix(Cfg))/binary>>,
    Dir = filename:dirname(Prefix),
    Names = case file:list_dir(Dir) of
        {ok, L} -> [hb_util:bin(filename:join(Dir, N)) || N <- L];
        {error, _} -> []
    end,
    lists:foreach(fun(File) ->
        Journal = case binary:longest_common_suffix([File, <<".tmp">>]) of
            4 -> binary:part(File, 0, byte_size(File) - 4);
            _ -> File
        end,
        case binary:longest_common_prefix([File, Prefix]) =:= byte_size(Prefix)
                andalso not lists:member(Journal, Keep) of
            true -> ok = file:delete(File);
            false -> ok
        end
    end, Names),
    St;
sweep_root_journals(St) -> St.

root_journal_prefix(Cfg) ->
    <<(hb_util:bin(maps:get(<<"state-file">>, Cfg, <<"bridge-state.json">>)))/binary, ".root-">>.

root_journal(Cfg, Root, Key) ->
    <<(root_journal_prefix(Cfg))/binary,
        (hb_util:human_id(crypto:hash(sha256, <<Root/binary, Key/binary>>)))/binary>>.

%% Every chain that is configured, each failing on its own.
scan(Cfg, Cursors, Opts) ->
    lists:foldl(
        fun(Chain, {Acc, Cur}) ->
            case maps:get(Chain, Cfg, undefined) of
                undefined -> {Acc, Cur};
                C ->
                    % A chain that raises fails alone: the others still scan.
                    Res = try scan_chain(Chain, C, maps:get(Chain, Cur, undefined), Opts)
                          catch Class:Reason:Trace ->
                              {error, element(2, failure(Class, Reason, Trace))}
                          end,
                    case Res of
                        {ok, Events, Next} -> {Acc ++ Events, Cur#{ Chain => Next }};
                        Error -> ?event(bridge, {scan_failed, Chain, scrub(Error)}), {Acc, Cur}
                    end
            end
        end, {[], Cursors}, [<<"base">>, <<"solana">>, <<"sui">>]).

scan_chain(<<"base">>, C, Cursor, Opts) ->
    case dev_bridge_attestor_chains:base_head(C, Opts) of
        {ok, Head} -> scan_base(C, Cursor, Head, Opts);
        Error -> Error
    end;
scan_chain(<<"solana">>, C, Cursor, Opts) ->
    Until = case Cursor of undefined -> undefined; null -> undefined; S -> S end,
    dev_bridge_attestor_chains:solana_scan(C, Until, Opts);
scan_chain(<<"sui">>, C, Cursor, Opts) ->
    Cur = case Cursor of
        #{ <<"deposit">> := D, <<"released">> := R } -> #{ deposit => undef(D), released => undef(R) };
        _ -> #{}
    end,
    case dev_bridge_attestor_chains:sui_scan(C, Cur, Opts) of
        {ok, Events, #{ deposit := D2, released := R2 }} ->
            {ok, Events, #{ <<"deposit">> => null_if(D2), <<"released">> => null_if(R2) }};
        Error -> Error
    end.

%% Base is read up to `Head' in `log-range' windows, at most `log-windows' of
%% them a pass. One window a pass read 2,000 blocks per pass while Base made
%% ~3,000 in a ten-minute pass (200 ms blocks), so two members' cursors fell
%% hours behind and stayed there, and no deposit past them could be endorsed
%% (2026-11-28). A window that fails after the first ends the pass's scan at
%% the last window read; the first failing is the scan failing.
scan_base(C, Cursor, Head, Opts) ->
    scan_base_with(C, Cursor, Head,
        fun(From, To) -> dev_bridge_attestor_chains:base_scan(C, From, To, Opts) end).

scan_base_with(C, Cursor, Head, Scan) ->
    Range = hb_util:int(maps:get(<<"log-range">>, C, 2000)),
    Windows = hb_util:int(maps:get(<<"log-windows">>, C, 50)),
    scan_base_windows(C, Cursor, Head, Scan, Range, Windows, Windows, []).

scan_base_windows(_C, Cursor, _Head, _Scan, _Range, 0, _Max, Acc) ->
    {ok, Acc, Cursor};
scan_base_windows(C, Cursor, Head, Scan, Range, Left, Max, Acc) ->
    From = case Cursor of undefined -> hb_util:int(maps:get(<<"from-block">>, C, Head)); N -> N + 1 end,
    To = min(Head, From + Range - 1),
    case To < From of
        true -> {ok, Acc, Cursor};
        false ->
            case Scan(From, To) of
                {ok, Events} -> scan_base_windows(C, To, Head, Scan, Range, Left - 1, Max, Acc ++ Events);
                Error when Left =:= Max -> Error;
                _ -> {ok, Acc, Cursor}
            end
    end.

undef(null) -> undefined;
undef(X) -> X.
null_if(undefined) -> null;
null_if(X) -> X.

%% Deposits wait here until PUSD shows them minted; releases until the
%% withdrawal is no longer pending.
remember(Found, St = #{ deposits := D, releases := R }) ->
    lists:foldl(
        fun(E = #{ kind := deposit, chain := Chain, nonce := N }, S) ->
                S#{ deposits := (maps:get(deposits, S))#{ deposit_id(Chain, N) => E } };
           (E = #{ kind := released }, S) ->
                case local_withdrawal(maps:get(id, E), S) of
                    false -> S;
                    Id -> S#{ releases := (maps:get(releases, S))#{ Id => E } }
                end
        end, St#{ deposits := D, releases := R }, Found).

%% Each unminted deposit this node saw is a mint certificate it may author,
%% on a chain it scans (a state file may hold one from a chain since dropped).
attest_deposits(Info, St = #{ deposits := Deps, cfg := Cfg }) ->
    maps:fold(
        fun(Id, #{ chain := Chain, nonce := N } = E, S) ->
            case (not attested_chain(Chain, Cfg)) orelse minted(Info, Chain, N) of
                true -> S#{ deposits := maps:remove(Id, maps:get(deposits, S)) };
                false ->
                    committee_plan(<<"mint:", Id/binary>>, #{
                        <<"action">> => <<"Bridge-Mint">>,
                        <<"deposit-id">> => Id, <<"chain">> => Chain,
                        <<"token">> => maps:get(token, E), <<"recipient">> => maps:get(recipient, E),
                        <<"quantity">> => hb_util:bin(maps:get(amount, E))
                    }, S)
            end
        end, St, Deps).

%% @doc Each open proposal this node's operator approved is an Attestor-Apply
%% certificate this node may author, and the only one it endorses: the person
%% decides, the node holds the key.
apply_proposals(Info, St = #{ me := Me }) ->
    lists:foldl(fun(P, S) ->
        case maps:get(<<"status">>, P, <<>>) =:= <<"open">>
                andalso maps:get(Me, maps:get(<<"approvals">>, P, #{}), false) =:= true of
            true ->
                Id = integer_to_binary(hb_util:int(maps:get(<<"id">>, P))),
                committee_plan(<<"apply:", Id/binary>>, #{ <<"action">> => <<"Attestor-Apply">>,
                    <<"proposal-id">> => Id }, S);
            false -> S
        end
    end, St, [P || P <- maps:get(<<"proposals">>, Info, []), is_map(P)]).

%% @doc The chain signatures this member serves (chain-sig), made from its
%% verified replica only: its release signature for each pending withdrawal,
%% and its signature for each chain over each applied change it was a prior
%% member for. Chain signatures are never stored on the root; a claimer or
%% set-relayer collects k of them from the members and the chain checks them.
%% A record this node cannot sign (a chain it does not run) is skipped alone.
chain_signatures(Info, Withdrawals, Epoch, St = #{ me := Me, cfg := Cfg, keys := Keys }) ->
    Namespace = hb_util:int(maps:get(<<"namespace">>, Info, 0)),
    Releases = maps:from_list([{Id, Sig} || W <- Withdrawals, is_map(W),
        maps:get(<<"status">>, W, <<>>) =:= <<"pending">>,
        attested_chain(maps:get(<<"chain">>, W, undefined), Cfg),
        Id <- [hb_util:bin(maps:get(<<"id">>, W, <<>>))],
        Sig <- [try withdrawal_signature(W, Epoch, Cfg, Keys, Namespace) catch _:_ -> skip end],
        Sig =/= skip]),
    Changes = maps:from_list([{integer_to_binary(hb_util:int(maps:get(<<"id">>, P))), Sigs}
        || P <- maps:get(<<"proposals">>, Info, []), is_map(P),
        maps:get(<<"status">>, P, <<>>) =:= <<"applied">>,
        lists:any(fun(M) -> maps:get(<<"ao">>, M, <<>>) =:= Me end, maps:get(<<"prior">>, P, [])),
        Sigs <- [proposal_signatures(P, Cfg, Keys)], map_size(Sigs) > 0]),
    Sigs = #{ withdrawal => Releases, proposal => Changes },
    St#{ chain_sigs => Sigs }.

%% @doc Hand the pass's signatures to the request side, replaced only when
%% they change. Called by the loop after each pass.
publish_chain_sigs(St = #{ me := Me, chain_sigs := Sigs }) ->
    Slot = maps:get(slot, St, 1),
    case catch ets:lookup(served_table(Slot), chain_sigs) of
        [{chain_sigs, {Me, Sigs}}] -> ok;
        _ -> serve(Slot, {chain_sigs, {Me, Sigs}})
    end;
publish_chain_sigs(_St) -> ok.

%% @doc One row of what requests read: a table per root that only its loop
%% writes (protected), and gone with it. Only the loop calls this.
serve(Slot, Row) ->
    Table = served_table(Slot),
    case ets:whereis(Table) of
        undefined -> ets:new(Table, [named_table, protected, set, {read_concurrency, true}]);
        _ -> ok
    end,
    true = ets:insert(Table, Row).

%% @doc A request's answer from the published row: nothing is signed for it.
served_chain_sig(Slot, {Kind, Id}) ->
    try ets:lookup(served_table(Slot), chain_sigs) of
        [{chain_sigs, {Me, Sigs}}] -> chain_sig_answer(Kind, Id, #{ me => Me, chain_sigs => Sigs });
        [] -> {error, not_found}
    catch error:badarg -> {error, not_found}
    end.

chain_sig_answer(Kind, Id, St = #{ me := Me }) ->
    case maps:find(Id, maps:get(Kind, maps:get(chain_sigs, St, #{}), #{})) of
        {ok, Sig} when Kind =:= withdrawal ->
            {ok, #{ <<"signer">> => Me, <<"withdrawal">> => Id, <<"sig">> => Sig }};
        {ok, Sigs} ->
            {ok, maps:merge(Sigs, #{ <<"signer">> => Me, <<"proposal">> => Id })};
        error -> {error, not_found}
    end.

%%% Committee certificates ------------------------------------------------------

%% @doc A committee action this node may author, in priority order. Every root
%% mutation that needs a majority is ONE inline root certificate (pusd.lua
%% Root-Execute): this member signs the operation, a strict majority endorses
%% it off-chain, one carrier lands it. There is no per-member vote to send.
committee_plan(Key, Tags, St) ->
    St#{ committee => maps:get(committee, St, []) ++ [{Key, Tags}] }.

%% @doc At most one committee certificate in flight. A committee action decides
%% one record and the record keys it: the plan key (with the epoch the intent
%% states) is the journal key, so what was journalled first for a record is
%% what that record publishes until it lands, and a second member's copy, or
%% this member's replay, decides nothing at the root and spends no sequence.
%% One that cannot be endorsed is forgotten (publish_root_certificate) and the
%% next pass plans it afresh; plans take turns, so one this member's peers
%% will not endorse yet (a deposit they have not scanned) never blocks the
%% rest.
%%
%% Every member plans the same records, and each used to land its own carrier
%% for each: every prod mint of 2026-11-16 was carried three times (one
%% executes, two decide nothing at the root and still pay Arweave and take a
%% root slot each). One member is the record's author (`author/2'); the
%% others publish it only once it has stayed open in their own view for a
%% resend window, so a member that is down delays a record, never loses it.
committee_certificate(Epoch, St0 = #{ cfg := Cfg, sent := Sent }) ->
    Now = os:system_time(millisecond),
    Key = fun(Plan) -> <<"root-cert:", (integer_to_binary(Epoch))/binary, ":", Plan/binary>> end,
    St1 = lists:foldl(fun({Plan, _}, S) -> planned(Key(Plan), S) end, St0,
        maps:get(committee, St0, [])),
    Since = maps:from_list([{K, maps:get(K, maps:get(open_since, St1, #{}), Now)}
        || {Plan, _} <- maps:get(committee, St1, []), K <- [Key(Plan)]]),
    St = St1#{ open_since => Since },
    Due = [P || P = {Plan, Tags} <- maps:get(committee, St, []),
        Now - maps:get(Key(Plan), Sent, 0) >= resend_ms(Cfg),
        operator_record(Tags) orelse author(Key(Plan), St)
            orelse Now - maps:get(Key(Plan), Since) >= resend_ms(Cfg)],
    case Due of
        [] -> St;
        _ ->
            Turn = maps:get(committee_turn, St, 0),
            {Plan, Tags} = lists:nth(Turn rem length(Due) + 1, Due),
            start_root_publication(Key(Plan), Tags, St#{ committee_turn => Turn + 1 })
    end.

%% @doc Is this member the author of the record `Key' names? One member per
%% record, the same on every member: the key's hash over the member count,
%% against this member's place in the set its view holds.
author(Key, #{ index := Index, root_certificate_info := Info }) ->
    erlang:phash2(Key, max(1, length(maps:get(<<"attestors">>, Info, [])))) =:= Index;
author(_, _) -> true.

%% A lane move is planned only by its source lane's operator
%% (`own_lane_plans/9'), so the planner is its one author.
operator_record(#{ <<"action">> := <<"Ledger-Move-Root">> }) -> true;
operator_record(_) -> false.

committee_action(A) ->
    lists:member(A, [<<"Bridge-Mint">>, <<"Ledger-Exit">>, <<"Ledger-Move-Root">>,
        <<"Bridge-Released">>, <<"Ledger-Credited">>, <<"Attestor-Apply">>]).

%% A release is certified only on a chain this node scans: an Arweave payout
%% is its own proof, and the root takes no certificate for one.
acknowledge(Withdrawals, St = #{ releases := Rel, cfg := Cfg }) ->
    Pending = maps:from_list([{maps:get(<<"id">>, W), true} || W <- Withdrawals,
        maps:get(<<"status">>, W, <<>>) =:= <<"pending">>,
        attested_chain(maps:get(<<"chain">>, W, undefined), Cfg)]),
    maps:fold(
        fun(Id, E, S) ->
            case maps:is_key(Id, Pending) of
                false -> S#{ releases := maps:remove(Id, maps:get(releases, S)) };
                true ->
                    % A release certificate names the destination transaction
                    % this node saw; without one there is nothing to certify.
                    case hb_util:bin(maps:get(tx, E, <<>>)) of
                        <<>> -> S;
                        Tx -> committee_plan(<<"released:", Id/binary>>, #{
                            <<"action">> => <<"Bridge-Released">>, <<"withdrawal-id">> => Id,
                            <<"dest-tx">> => Tx }, S)
                    end
            end
        end, St, Rel).

%%% Fast ledgers --------------------------------------------------------------

credit_processed(Info, CreditId) ->
    Credit = maps:get(<<"credit">>, Info, #{}),
    Floor = hb_util:int(maps:get(<<"floor">>, Credit, 0)),
    N = hb_util:int(CreditId),
    N =< Floor orelse lists:member(N,
        [hb_util:int(X) || X <- maps:get(<<"above">>, Credit, [])]).

credit_plans(Root, Ledger, LaneInfo, Deposits) ->
    lists:filtermap(
        fun(D) ->
            case {maps:get(<<"ledger">>, D, <<>>), maps:get(<<"status">>, D, <<>>)} of
                {Ledger, <<"ready">>} ->
                    DepositId = maps:get(<<"id">>, D),
                    CreditId = maps:get(<<"creditId">>, D),
                    case credit_processed(LaneInfo, CreditId) of
                        true ->
                            {true, {root,
                                <<"lane-credited:", DepositId/binary>>,
                                #{ <<"action">> => <<"Ledger-Credited">>,
                                   <<"depositid">> => DepositId }}};
                        false ->
                            {true, {lane,
                                <<"lane-credit:", Ledger/binary, ":", CreditId/binary>>,
                                #{ <<"action">> => <<"Ledger-Credit">>, <<"root">> => Root,
                                   <<"depositid">> => DepositId, <<"creditid">> => CreditId,
                                   <<"account">> => maps:get(<<"account">>, D),
                                   <<"quantity">> => maps:get(<<"quantity">>, D) }}}
                    end;
                _ -> false
            end
        end,
        Deposits
    ).

exit_receipts(Receipts) ->
    maps:from_list([
        {maps:get(<<"key">>, R), R}
    || R <- Receipts, is_map(R), maps:is_key(<<"key">>, R)
    ]).

exit_plans(Ledger, LaneExits, Receipts) ->
    ReceiptMap = exit_receipts(Receipts),
    lists:filtermap(
        fun(E) ->
            case maps:get(<<"status">>, E, <<>>) of
                <<"pending">> ->
                    ExitId = maps:get(<<"id">>, E),
                    Key = <<Ledger/binary, "|", ExitId/binary>>,
                    case maps:find(Key, ReceiptMap) of
                        error ->
                            {true, {root,
                                <<"lane-exit:", Key/binary>>,
                                #{ <<"action">> => <<"Ledger-Exit">>, <<"ledger">> => Ledger,
                                   <<"exit-id">> => ExitId, <<"account">> => maps:get(<<"account">>, E),
                                   <<"chain">> => maps:get(<<"chain">>, E),
                                   <<"token">> => maps:get(<<"token">>, E),
                                   <<"recipient">> => maps:get(<<"to">>, E),
                                   <<"quantity">> => maps:get(<<"quantity">>, E) }}};
                        {ok, R} ->
                            Status = maps:get(<<"status">>, R),
                            Extra = case Status of
                                <<"accepted">> -> #{ <<"withdrawalid">> => maps:get(<<"withdrawalId">>, R) };
                                <<"rejected">> -> #{ <<"error">> => maps:get(<<"error">>, R) }
                            end,
                            {true, {lane,
                                <<"lane-result:", Key/binary, ":", Status/binary>>,
                                maps:merge(#{ <<"action">> => <<"Ledger-Exit-Result">>,
                                    <<"exitid">> => ExitId, <<"status">> => Status }, Extra)}}
                    end;
                _ -> false
            end
        end,
        LaneExits
    ).

move_receipts(Receipts) ->
    maps:from_list([
        {maps:get(<<"key">>, R), R}
    || R <- Receipts, is_map(R), maps:is_key(<<"key">>, R)
    ]).

%% @doc Root certificates for pending locks whose exact source and destination
%% are both in this node's registered/configured ledger intersection. The
%% certificate carries the epoch.
%%
%% Only the oldest `?MOVE_PLAN_LIMIT' per lane, each with the lane's lock time
%% (`move-at') so the root can expire it. Every move is its own Arweave
%% carrier, one in flight per member; planning all of them (2,641 on L1,
%% 2026-11-16) scattered carriers across the whole backlog, held the root's
%% move watermark still and sent ids past its 1,000-id window, which the root
%% refuses without a receipt. Every member plans the same oldest set from its
%% own replica, so endorsements still match.
move_root_plans(_Epoch, Ledger, LaneMoves, Receipts, Allowed) ->
    ReceiptMap = move_receipts(Receipts),
    Due = lists:filtermap(
        fun(M) ->
            MoveId = maps:get(<<"id">>, M, <<>>),
            Destination = maps:get(<<"destination">>, M, <<>>),
            Account = maps:get(<<"account">>, M, <<>>),
            Quantity = maps:get(<<"quantity">>, M, <<>>),
            Eligible = is_binary(MoveId) andalso MoveId =/= <<>>
                andalso decimal(MoveId)
                andalso is_binary(Destination) andalso is_binary(Account)
                andalso is_binary(Quantity)
                andalso maps:get(<<"status">>, M, <<>>) =:= <<"pending">>
                andalso maps:get(<<"source">>, M, <<>>) =:= Ledger
                andalso maps:is_key(Destination, Allowed),
            case Eligible of
                false -> false;
                true ->
                    Key = <<Ledger/binary, "|", MoveId/binary>>,
                    case maps:is_key(Key, ReceiptMap) of
                        true -> false;
                        false ->
                            Tags = #{ <<"action">> => <<"Ledger-Move-Root">>,
                                   <<"source">> => Ledger,
                                   <<"destination">> => Destination,
                                   <<"move-id">> => MoveId,
                                   <<"account">> => Account,
                                   <<"quantity">> => Quantity },
                            {true, {binary_to_integer(MoveId), {root,
                                <<"ledger-move-root:", Key/binary>>,
                                case maps:get(<<"at">>, M, undefined) of
                                    At when is_integer(At), At > 0 ->
                                        Tags#{ <<"move-at">> => integer_to_binary(At) };
                                    _ -> Tags
                                end}}}
                    end
            end
        end,
        [M || M <- LaneMoves, is_map(M)]
    ),
    [Plan || {_, Plan} <- lists:sublist(lists:keysort(1, Due), ?MOVE_PLAN_LIMIT)].

decimal(Bin) -> re:run(Bin, <<"^[0-9]{1,18}$">>, [{capture, none}]) =:= match.

%% @doc A durable root receipt drives both destinations independently. This
%% remains retryable after the source lane has finalized and stopped publishing
%% a pending move.
move_receipt_plans(Root, Receipts, Allowed) ->
    lists:append([
        move_receipt_plan(Root, R, Allowed)
    || R <- Receipts, is_map(R)
    ]).

move_receipt_plan(Root, R, Allowed) ->
    Source = maps:get(<<"source">>, R, <<>>),
    Destination = maps:get(<<"destination">>, R, <<>>),
    MoveId = maps:get(<<"moveId">>, R, <<>>),
    Account = maps:get(<<"account">>, R, <<>>),
    Quantity = maps:get(<<"quantity">>, R, <<>>),
    Status = maps:get(<<"status">>, R, <<>>),
    Epoch = maps:get(<<"epoch">>, R, undefined),
    EpochText = try integer_to_binary(hb_util:int(Epoch)) catch _:_ -> undefined end,
    Error = maps:get(<<"error">>, R, <<>>),
    Eligible = maps:get(<<"root">>, R, <<>>) =:= Root
        andalso is_binary(Source) andalso is_binary(Destination)
        andalso is_binary(MoveId) andalso MoveId =/= <<>>
        andalso is_binary(Account) andalso is_binary(Quantity)
        andalso maps:is_key(Source, Allowed)
        andalso (Destination =:= Root orelse maps:is_key(Destination, Allowed))
        andalso (Status =:= <<"accepted">> orelse Status =:= <<"rejected">>)
        andalso is_binary(EpochText)
        andalso (Status =/= <<"rejected">> orelse
            (is_binary(Error) andalso Error =/= <<>>)),
    case Eligible of
        false -> [];
        true ->
            Common = #{ <<"root">> => Root, <<"source">> => Source,
                <<"destination">> => Destination, <<"moveid">> => MoveId,
                <<"account">> => Account, <<"quantity">> => Quantity,
                <<"status">> => Status,
                <<"attestorepoch">> => EpochText },
            ResultExtra = case Status of
                <<"rejected">> -> #{ <<"error">> => Error };
                <<"accepted">> -> #{}
            end,
            Result = {{lane, Source},
                <<"ledger-move-result:", Source/binary, ":", MoveId/binary,
                  ":", Status/binary>>,
                maps:merge(Common#{ <<"action">> => <<"Ledger-Move-Result">> },
                    ResultExtra)},
            case Status of
                _ when Destination =:= Root -> [Result];
                <<"rejected">> -> [Result];
                <<"accepted">> ->
                    case maps:get(<<"creditId">>, R, undefined) of
                        CreditId when is_binary(CreditId), CreditId =/= <<>> ->
                            Credit = {{lane, Destination},
                                <<"ledger-move-credit:", Destination/binary, ":",
                                  CreditId/binary>>,
                                Common#{ <<"action">> => <<"Ledger-Move-Credit">>,
                                    <<"creditid">> => CreditId }},
                            [Credit, Result];
                        _ -> []
                    end
            end
    end.

%% @doc Only a lane's registered authority signs its relinquishment. Other
%% committee members approve the resulting canonical-root intent, not a claim
%% read from an untrusted lane's HTTP state. One certificate releases as many
%% pending exits, lowest id first, as its carrier holds. The key names the
%% sequence, not the batch: the first batch journalled for a sequence is the
%% one published, so exits arriving meanwhile wait for the next sequence
%% instead of minting a competing carrier.
root_release_plans(Root, Ledger, Registry, Moves, Receipts, Epoch, Committee, Rows, Me) ->
    Row = case Rows of RowsMap when is_map(RowsMap) -> maps:get(Ledger, RowsMap, #{}); _ -> #{} end,
    Busy = maps:get(<<"status">>, Row, <<>>) =:= <<"pending">>
        andalso maps:get(<<"epoch">>, Row, -1) =:= Epoch,
    case (catch lane_authority(Registry)) =:= Me andalso not Busy of
        false -> [];
        true ->
            Settled = move_receipts(Receipts),
            Pending = [M || M <- Moves, is_map(M),
                maps:get(<<"status">>, M, <<>>) =:= <<"pending">>,
                maps:get(<<"root">>, M, <<>>) =:= Root,
                maps:get(<<"source">>, M, <<>>) =:= Ledger,
                maps:get(<<"destination">>, M, <<>>) =:= Root,
                is_binary(maps:get(<<"id">>, M, undefined)),
                not maps:is_key(<<Ledger/binary, "|", (maps:get(<<"id">>, M))/binary>>, Settled)],
            case lists:sort(fun(A, B) ->
                    hb_util:int(maps:get(<<"id">>, A)) =< hb_util:int(maps:get(<<"id">>, B))
                end, Pending) of
                [] -> [];
                Sorted ->
                    Sequence = integer_to_binary(hb_util:int(maps:get(<<"sequence">>, Row, 0)) + 1),
                    EpochText = integer_to_binary(Epoch),
                    Operation = #{<<"action">> => <<"Ledger-Release">>, <<"ledger">> => Ledger,
                        <<"attestor-epoch">> => EpochText, <<"root-sequence">> => Sequence},
                    Batch = release_batch(Sorted, Operation, root_operation_budget(Committee), []),
                    [{root, <<"root-release:", Ledger/binary, ":", EpochText/binary, ":",
                            Sequence/binary>>, #{
                        <<"action">> => <<"Ledger-Release">>, <<"ledger">> => Ledger,
                        <<"moves">> => Batch, <<"rootsequence">> => Sequence}}]
            end
    end.

%% @doc Bytes left for `Root-Operation' in a carrier. Arweave allows 2,048
%% bytes of tag names and values; the rest of a carrier is 1,234 fixed bytes
%% (protocol tags, intent id, the 1,024-byte RSA authorization) plus one
%% 66-byte endorsement per member of a strict majority.
root_operation_budget(Committee) ->
    2048 - 1234 - 66 * (Committee div 2 + 1).

%% @doc The longest prefix of the pending exits whose operation fits the
%% budget. The first exit always goes, so an oversized one fails visibly at
%% assembly instead of silently never being released.
release_batch([Move | Rest], Operation, Budget, Entries) ->
    Next = [<<(maps:get(<<"id">>, Move))/binary, ":", (maps:get(<<"account">>, Move))/binary,
        ":", (maps:get(<<"quantity">>, Move))/binary>> | Entries],
    Fits = byte_size(hb_json:encode(Operation#{<<"moves">> => join_moves(Next)})) =< Budget,
    case Fits orelse Entries =:= [] of
        true -> release_batch(Rest, Operation, Budget, Next);
        false -> join_moves(Entries)
    end;
release_batch([], _Operation, _Budget, Entries) -> join_moves(Entries).

join_moves(Reversed) -> iolist_to_binary(lists:join(<<",">>, lists:reverse(Reversed))).

%% @doc One publisher per loop, off the loop. Only a successful POST starts
%% the resend delay; the canonical root receipt, not that POST, settles the
%% source move.
%%
%% Nothing is published from a root view that is not at the root's head. A
%% view behind it still holds records the root has decided: a journalled
%% carrier would be POSTed again, long after it landed. Behind by an hour, every member
%% kept re-planning three mints that had landed, and every publication status
%% read "publication failed; retained for retry" (2026-11-16).
start_root_publication(Key, Tags, St0 = #{cfg := Cfg, sent := Sent}) ->
    St = planned(Key, St0),
    case maps:is_key(root_publication, St) orelse not at_head(St) orelse
            os:system_time(millisecond) - maps:get(Key, Sent, 0) < resend_ms(Cfg) of
        true -> St;
        false ->
            Parent = self(),
            {Pid, Ref} = spawn_monitor(fun() ->
                watch_root_publisher_parent(Parent),
                Result = try publish_root_certificate(Key, Tags, St)
                    catch
                        error:{not_endorsed, _} -> {error, not_endorsed};
                        Class:Reason ->
                            ?event(bridge, {root_publication_crashed, Key,
                                element(2, failure(Class, Reason, []))}),
                            {error, root_publication_failed}
                end,
                Parent ! {root_publication_done, self(), Result}
            end),
            St#{root_publication => {Pid, Ref, Key}}
    end.

%% Is the root view this pass acts on at the root's head?
at_head(St) -> maps:get(stopped, maps:get(replica, St, #{}), null) =:= null.

%% What the status says of a failed publication: a fixed text, never a
%% response body.
publication_error({error, not_endorsed}) ->
    <<"Root certificate not endorsed by a majority yet; planned again next pass">>;
publication_error({error, #{ <<"status">> := Status }}) when is_integer(Status) ->
    <<"Arweave refused the root certificate carrier (status ",
        (integer_to_binary(Status))/binary, "); retained for retry">>;
publication_error(_) ->
    <<"Root certificate publication failed; retained for retry">>.

%% @doc Stop the worker when its attestor stops without linking worker failures
%% back into the attestor. The watcher exits when the worker exits, including a
%% normal completion, so it retains no process or monitor after the job ends.
watch_root_publisher_parent(Parent) ->
    Worker = self(),
    spawn_link(fun() ->
        ParentRef = erlang:monitor(process, Parent),
        WorkerRef = erlang:monitor(process, Worker),
        receive
            {'DOWN', ParentRef, process, Parent, _} -> exit(shutdown);
            {'DOWN', WorkerRef, process, Worker, _} -> ok
        end
    end).

%% @doc Persist public signed artifacts before collection and publication.
%% Each retry reads the same carrier, including its fee, anchor and signature.
publish_root_certificate(Key, Tags, St = #{cfg := Cfg, opts := Opts, me := Me,
        root_certificate_info := Info}) ->
    Root = maps:get(<<"pusd">>, Cfg),
    Epoch = hb_util:int(maps:get(<<"epoch">>, Info)),
    Sequence = case maps:find(<<"rootsequence">>, Tags) of
        {ok, Seq} -> #{<<"root-sequence">> => Seq};
        error -> #{}
    end,
    Payload = (maps:merge(maps:remove(<<"rootsequence">>, Tags), Sequence))#{<<"target">> => Root,
        <<"author">> => Me, <<"certificate-version">> => <<"pusd-root/v1">>,
        <<"attestor-epoch">> => integer_to_binary(Epoch)},
    File = root_journal(Cfg, Root, Key),
    % The key names the root sequence, not the batch: what was journalled
    % first for it is what this sequence publishes, whatever a later pass plans.
    Saved = case file:read_file(File) of
        {ok, Bin} -> binary_to_term(Bin, [safe]);
        {error, enoent} ->
            Intent = hb_message:commit(Payload, Opts, <<"ans104@1.0">>),
            Initial = #{payload => Payload, intent => Intent},
            save_root_publication(File, Initial),
            Initial;
        {error, Reason} -> error({root_journal_unreadable, Reason})
    end,
    Carrier = case maps:find(carrier, Saved) of
        {ok, Transaction} -> Transaction;
        error ->
            Members = maps:get(<<"attestors">>, Info),
            Intent0 = maps:get(intent, Saved),
            TagRows = case collect_root_carrier(Root, Epoch, Members, Intent0, St) of
                {ok, #{<<"tags">> := Rows}} -> Rows;
                NotEndorsed ->
                    % Nothing was signed for L1: forget the intent, so the
                    % next pass plans this sequence afresh (fail closed).
                    _ = file:delete(File),
                    error({not_endorsed, NotEndorsed})
            end,
            {ok, Price} = hb_ao:resolve(#{<<"device">> => <<"arweave@2.9">>},
                #{<<"path">> => <<"/price">>, <<"size">> => 0}, Opts),
            {ok, Anchor} = hb_ao:resolve(#{<<"device">> => <<"arweave@2.9">>},
                #{<<"path">> => <<"/tx_anchor">>}, Opts),
            Unsigned = ar_tx:normalize(#tx{format = 2, data = <<>>, data_size = 0,
                anchor = Anchor, reward = hb_util:int(Price),
                tags = [{maps:get(<<"name">>, T), maps:get(<<"value">>, T)}
                    || T <- hb_util:message_to_ordered_list(TagRows)]}),
            Signed = ar_tx:normalize(ar_tx:sign(Unsigned,
                hb_opts:get(priv_wallet, no_viable_wallet, Opts))),
            save_root_publication(File, Saved#{carrier => Signed}),
            Signed
    end,
    Message = hb_message:convert(Carrier, <<"structured@1.0">>, <<"tx@1.0">>, Opts),
    hb_ao:resolve(#{<<"device">> => <<"arweave@2.9">>},
        Message#{<<"path">> => <<"tx">>, <<"method">> => <<"POST">>}, Opts).

%% @doc Flush the signed bytes before atomically replacing the public journal.
save_root_publication(File, State) ->
    ok = filelib:ensure_dir(File),
    Tmp = <<File/binary, ".tmp">>,
    ok = file:write_file(Tmp, term_to_binary(State), [raw, binary, sync]),
    ok = file:rename(Tmp, File).

%% @doc Request proofs concurrently. Location records are routing hints only:
%% the assembler checks every proof against the verified membership snapshot.
collect_root_carrier(Root, Epoch, Members, Intent, St = #{opts := Opts}) ->
    Parent = self(),
    Ref = make_ref(),
    Workers = [spawn(fun() ->
        Proof = try request_root_proof(Member, Intent, St) catch _:_ -> #{} end,
        Parent ! {Ref, Proof}
    end) || Member <- Members],
    Request = #{<<"path">> => <<"assemble">>, <<"root">> => Root, <<"epoch">> => Epoch,
        <<"committee">> => Members, <<"intent">> => Intent},
    try collect_root_proofs(Ref, length(Workers), [], Request,
            erlang:monotonic_time(millisecond) + 65000, Opts)
    after lists:foreach(fun(Pid) -> exit(Pid, kill) end, Workers)
    end.

%% @doc Stop as soon as the same root verifier accepts a majority certificate.
collect_root_proofs(_Ref, 0, _Proofs, _Request, _Deadline, _Opts) -> {error, no_majority};
collect_root_proofs(Ref, Pending, Proofs, Request, Deadline, Opts) ->
    receive
        {Ref, Proof} ->
            Next = [Proof | Proofs],
            case hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
                    Request#{<<"proofs">> => Next}, Opts) of
                {ok, _} = Ready -> Ready;
                _ -> collect_root_proofs(Ref, Pending - 1, Next, Request, Deadline, Opts)
            end
    after max(0, Deadline - erlang:monotonic_time(millisecond)) -> {error, endorsement_timeout}
    end.

%% @doc Local requests traverse the same verified-state policy as remote ones.
request_root_proof(#{<<"ao">> := Me}, Intent, St = #{me := Me}) ->
    {ok, Proof} = endorse_from(maps:get(slot, St, 1), Intent, #{}),
    Proof;
request_root_proof(#{<<"ao">> := Address}, Intent, #{opts := Opts}) ->
    {ok, Location} = hb_ao:resolve(#{<<"device">> => <<"location@1.0">>},
        #{<<"path">> => Address, <<"variant">> => <<"ao.N.1">>}, Opts),
    Node = hb_ao:get(<<"url">>, Location, Opts),
    fetch_root_proof(Node, Intent, Opts).

%% @doc Send the exact signed intent using HyperBEAM's ANS-104 HTTP codec.
fetch_root_proof(Node, Intent, Opts) ->
    {ok, Response} = hb_http:post(Node, <<"/~bridge-attestor@1.0/root-endorse">>,
        Intent#{<<"accept">> => <<"application/json">>},
        Opts#{<<"http-codec">> => <<"ans104@1.0">>}),
    Result = case maps:get(<<"body">>, Response, Response) of
        Bin when is_binary(Bin) -> hb_json:decode(Bin);
        Map -> Map
    end,
    maps:with([<<"signer">>, <<"intent-id">>, <<"signature">>], Result).

fast_ledger_node(Spec, Cfg) when is_binary(Spec) -> Spec;
fast_ledger_node(Spec, Cfg) when is_map(Spec) ->
    maps:get(<<"node">>, Spec, maps:get(<<"scheduler-url">>, Cfg));
fast_ledger_node(_, Cfg) -> maps:get(<<"scheduler-url">>, Cfg).

relay_fast_ledgers(Info, Deposits, Receipts, MoveReceipts, Epoch,
        St = #{ cfg := Cfg }) ->
    Root = maps:get(<<"pusd">>, Cfg),
    Allowed = fast_ledgers(maps:get(<<"ledgers">>, Info, #{}),
        maps:get(<<"fast-ledgers">>, Cfg, #{})),
    MovePlans = move_receipt_plans(Root, MoveReceipts, Allowed),
    St1 = dispatch_move_plans(MovePlans,
        lanes_seen(MovePlans, Allowed, Cfg, maps:get(opts, St)),
        St#{ fast_ledgers => Allowed }
    ),
    maps:fold(
        fun(Ledger, Spec, S0) ->
                    guard(<<"ledger:", Ledger/binary>>, S0, fun() ->
                        Node = fast_ledger_node(Spec, Cfg),
                        S = own_lane_plans(Root, Ledger, Node,
                            maps:get(Ledger, maps:get(<<"ledgers">>, Info, #{}), #{}),
                            MoveReceipts, Epoch, length(maps:get(<<"attestors">>, Info)),
                            Allowed, S0),
                        Needed = lane_needed(Ledger, Deposits,
                            lane_hint(Ledger, Node, maps:get(opts, S)))
                            orelse peer_settle_owed(Ledger, Node, Info, maps:get(opts, S)),
                        case Needed andalso lane_view(Ledger, Node, S) of
                            false -> S;
                            {ok, LaneView, Replica} ->
                                LaneInfo = key(<<"laneinfo">>, LaneView),
                                LaneExits = case key(<<"laneexits">>, LaneView) of
                                    L when is_list(L) -> L;
                                    _ -> []
                                end,
                                Plans = credit_plans(Root, Ledger, LaneInfo, Deposits)
                                    ++ exit_plans(Ledger, LaneExits, Receipts),
                                lists:foldl(
                                    fun({root, RetryKey, Tags = #{<<"action">> := A}}, Acc) ->
                                            case committee_action(A) of
                                                true -> committee_plan(RetryKey, Tags, Acc);
                                                false -> guard(RetryKey, Acc, fun() ->
                                                    once(RetryKey, Acc, fun() -> send(Tags, Acc) end) end)
                                            end;
                                       ({lane, RetryKey, Tags}, Acc) ->
                                        % Planned from the replica: it is
                                        % the evidence, at the replica's slot.
                                        Seen = #{ slot => maps:get(slot, Replica, unknown) },
                                        guard(RetryKey, Acc, fun() ->
                                            once_lane(RetryKey, Tags, Seen, Acc, fun() ->
                                                send_lane(Ledger, Node, Tags, Acc)
                                            end)
                                        end)
                                    end,
                                    replica_behind(maps:get(stopped, Replica, null),
                                        lane_peers(Ledger, LaneView, S)),
                                    Plans
                                );
                            {not_yet, Why} ->
                                (replica_behind(Why, S))#{ skipped := (maps:get(skipped, S))#{
                                    <<"ledger:", Ledger/binary>> => Why
                                } }
                        end
                    end)
        end,
        St1,
        Allowed
    ).

%% @doc The moves out of a lane this member operates (the root's registered
%% authority for it), read from the lane as its own node computes it: what
%% leaves a lane is its operator's word (`lane_move_evidence/2'). No other
%% member plans them, and none replays the lane for them. A lane that cannot
%% be read plans nothing this pass.
own_lane_plans(Root, Ledger, Node, Registry, MoveReceipts, Epoch, Committee, Allowed,
        St = #{ me := Me, opts := Opts }) ->
    case (catch lane_authority(Registry)) =:= Me of
        false -> St;
        true ->
            case catch lane_rows(Node, Ledger, <<"lanemoves">>, Opts) of
                Moves when is_list(Moves) ->
                    dispatch_move_plans(
                        move_root_plans(Epoch, Ledger, Moves, MoveReceipts, Allowed)
                        ++ root_release_plans(Root, Ledger, Registry, Moves, MoveReceipts,
                            Epoch, Committee, maps:get(root_intents, St, #{}), Me), #{}, St);
                _ -> St
            end
    end.

%% Note a replica the budget cut short (`replica_cut/2').
replica_behind(Stopped, St) ->
    St#{ replicas_behind => maps:get(replicas_behind, St, false) orelse replica_cut(Stopped, St) }.

%% @doc Is lane `Ledger' to be replicated this pass? Only while the root needs
%% its evidence (HYPERTOKEN_V2.md): a deposit the verified root holds ready
%% for it (enter), or an exit or a rebalancing move its own published rows
%% show pending (exit, move, and the result still to be relayed back). A peer
%% transfer between ledgers never needs one. The rows are read only as this
%% hint: everything planned or endorsed still comes from the verified replica,
%% so a node that hides work only delays its own lane, and a lane whose rows
%% cannot be read is replicated.
lane_needed(Ledger, Deposits, Hint) ->
    lists:any(fun(D) ->
            is_map(D) andalso maps:get(<<"ledger">>, D, <<>>) =:= Ledger
                andalso maps:get(<<"status">>, D, <<>>) =:= <<"ready">>
        end, Deposits)
        orelse case Hint of
            {ok, Rows} -> lists:any(fun(R) ->
                    is_map(R) andalso maps:get(<<"status">>, R, <<>>) =:= <<"pending">>
                end, Rows);
            _ -> true
        end.

%% @doc The lane's published exit and move rows, as its node serves them:
%% `{ok, Rows}' or `{error, _}'. An HTML body at 200 is a key the node does
%% not have, and so unreadable.
lane_hint(Ledger, Node, Opts) ->
    try
        {ok, lane_rows(Node, Ledger, <<"laneexits">>, Opts)}
    catch _:_ -> {error, unreadable}
    end.

lane_rows(Node, Ledger, Key, Opts) ->
    {ok, Res} = hb_http:get(Node, #{
        <<"path">> => <<"/", Ledger/binary, "~process@1.0/now/", Key/binary>>,
        <<"accept">> => <<"application/json">> }, Opts),
    Body = case Res of
        #{ <<"body">> := B } -> B;
        B when is_binary(B) -> B
    end,
    lane_rows_value(hb_json:decode(Body)).

%% A published key is JSON text, which a node may serve as a JSON string.
lane_rows_value(L) when is_list(L) -> L;
lane_rows_value(B) when is_binary(B) -> lane_rows_value(hb_json:decode(B)).

%% @doc The configured fast ledgers that the root registered, keyed by the
%% root's own spelling of each id. A node's config keys arrive lowercased
%% (HTTP-normalised), but a process id is case-sensitive: matching them
%% exactly found no ledger at all, so no root credit ever reached a lane.
fast_ledgers(Registered, Configured) ->
    ByLower = maps:fold(
        fun(K, Spec, Acc) -> Acc#{ hb_util:to_lower(K) => Spec } end,
        #{},
        Configured
    ),
    maps:fold(
        fun(Ledger, _, Acc) ->
            case maps:find(hb_util:to_lower(Ledger), ByLower) of
                {ok, Spec} -> Acc#{ Ledger => Spec };
                error -> Acc
            end
        end,
        #{},
        Registered
    ).

dispatch_move_plans(Plans, Seen, St = #{ cfg := Cfg }) ->
    Configured = maps:get(fast_ledgers, St, #{}),
    lists:foldl(
        fun({root, RetryKey, Tags = #{<<"action">> := <<"Ledger-Release">>}}, Acc) ->
            start_root_publication(RetryKey, Tags, Acc);
        ({root, RetryKey, Tags = #{<<"action">> := <<"Ledger-Move-Root">>}}, Acc) ->
            committee_plan(RetryKey, Tags, Acc);
        ({root, RetryKey, Tags}, Acc) ->
            guard(RetryKey, Acc, fun() ->
                once(RetryKey, Acc, fun() -> send(Tags, Acc) end)
            end);
        ({{lane, Ledger}, RetryKey, Tags}, Acc) ->
            guard(RetryKey, Acc, fun() ->
                once_lane(RetryKey, Tags, maps:get(Ledger, Seen), Acc, fun() ->
                    Spec = maps:get(Ledger, Configured),
                    send_lane(Ledger, fast_ledger_node(Spec, Cfg), Tags, Acc)
                end)
            end)
        end,
        St,
        Plans
    ).

%% @doc What each lane the plans message shows, as its own node publishes it
%% (`lane_seen/3').
lanes_seen(Plans, Allowed, Cfg, Opts) ->
    maps:from_list([{Ledger, lane_seen(fast_ledger_node(maps:get(Ledger, Allowed), Cfg),
            Ledger, Opts)}
        || Ledger <- lists:usort([L || {{lane, L}, _, _} <- Plans])]).

%% @doc A lane as its node publishes it: the slot it has computed, read FIRST,
%% then its info and moves, which are therefore at least that new. A part that
%% cannot be read is `unknown'. Read as a hint, like `lane_hint/3': all it can
%% do is hold back a message to that same lane, so a node that lies about its
%% lane only delays that lane.
lane_seen(Node, Ledger, Opts) ->
    Slot = lane_published(Node, Ledger, <<"at-slot">>, Opts),
    Info = lane_published(Node, Ledger, <<"laneinfo">>, Opts),
    Moves = lane_published(Node, Ledger, <<"lanemoves">>, Opts),
    #{ slot => case Slot of N when is_integer(N), N >= 0 -> N; _ -> unknown end,
       info => case Info of I when is_map(I) -> I; _ -> unknown end,
       moves => case Moves of L when is_list(L) -> L; _ -> unknown end }.

%% One published key of a lane, decoded; `unknown' when it cannot be read (an
%% HTML landing page at 200 does not decode).
lane_published(Node, Ledger, Key, Opts) ->
    try
        {ok, Res} = hb_http:get(Node, #{
            <<"path">> => <<"/", Ledger/binary, "~process@1.0/now/", Key/binary>>,
            <<"accept">> => <<"application/json">> }, Opts),
        published_value(case Res of
            #{ <<"body">> := B } -> B;
            B -> B
        end)
    catch _:_ -> unknown
    end.

%% A published key is JSON, which a node may serve as JSON text.
published_value(B) when is_binary(B) -> published_value(hb_json:decode(B));
published_value(#{ <<"ao-result">> := <<"body">>, <<"body">> := V }) -> published_value(V);
published_value(V) -> V.

%% @doc Does the lane visibly show this leg applied? A move result is applied
%% once the source no longer shows the move pending (pusd.lua never trims a
%% pending move, so a readable lane without the row has finished it); a move
%% credit once the destination's `moveCredit' watermark covers its credit id.
%% Nothing else, and nothing on a lane that cannot be read, is shown applied.
leg_applied(#{ <<"action">> := <<"Ledger-Move-Result">>, <<"moveid">> := Id },
        #{ moves := Moves }) when is_list(Moves) ->
    not lists:any(fun(M) ->
        is_map(M) andalso maps:get(<<"id">>, M, undefined) =:= Id
            andalso maps:get(<<"status">>, M, undefined) =:= <<"pending">>
    end, Moves);
leg_applied(#{ <<"action">> := <<"Ledger-Move-Credit">>, <<"creditid">> := Id },
        #{ info := Info }) when is_map(Info) ->
    watermark_has(maps:get(<<"moveCredit">>, Info, #{}), Id);
leg_applied(_Tags, _Seen) -> false.

%% An exact integer id under a `{floor, above}' watermark. An inexact floor or
%% id proves nothing.
watermark_has(#{ <<"floor">> := Floor } = Mark, Id) when is_integer(Floor) ->
    try binary_to_integer(Id) of
        N -> N =< Floor orelse lists:member(N, maps:get(<<"above">>, Mark, []))
    catch _:_ -> false
    end;
watermark_has(_, _) -> false.

%% @doc The one rule for a message to a lane: it is due when the lane does not
%% show its leg applied and either no copy of it was ever scheduled, or the
%% lane has computed past the slot the last copy was (`Seen''s slot, read
%% before the evidence that it is still unapplied). Until then that copy is
%% still queued, and another only lengthens the queue: a lane 15,000 slots
%% behind (L1, 2026-12-07) showed settled moves as pending, every pass re-sent
%% their receipts, and each copy put it a slot further behind.
lane_due(Key, Tags, Seen, LaneSent) ->
    not leg_applied(Tags, Seen) andalso
        case maps:find(Key, LaneSent) of
            error -> true;
            {ok, Last} ->
                case maps:get(slot, Seen, unknown) of
                    Computed when is_integer(Computed) -> Computed > Last;
                    _ -> false
                end
        end.

%% Send a lane message when `lane_due/4' says so, and remember the slot the
%% lane's scheduler gave it. A send that fails keeps the last copy's slot, and
%% a reply that names no slot records none: either is due again next pass.
%% Held in memory, as `sent' is: a restart re-sends each unapplied leg once.
once_lane(Key, Tags, Seen, St0, Fun) ->
    St = case leg_applied(Tags, Seen) of
        true -> St0;
        false -> planned(Key, St0)
    end,
    LaneSent = maps:get(lane_sent, St, #{}),
    case lane_due(Key, Tags, Seen, LaneSent) of
        false -> St;
        true ->
            case Fun() of
                {ok, Res} ->
                    St#{ lane_sent => case scheduled_slot(Res) of
                        none -> maps:remove(Key, LaneSent);
                        Slot -> LaneSent#{ Key => Slot }
                    end };
                Other -> error({send_failed, Other})
            end
    end.

%% The slot a scheduler's reply assigned, or `none'.
scheduled_slot(Res) ->
    try hb_util:int(maps:get(<<"slot">>, Res)) of
        Slot when Slot >= 0 -> Slot;
        _ -> none
    catch _:_ -> none
    end.

%% One withdrawal or proposal PUSD published that this node cannot sign (a
%% malformed address, a chain it does not run) is skipped and shown in
%% `status', instead of failing every pass and halting the rest.
guard(Key, St, Fun) ->
    try Fun()
    catch C:R:T ->
        {Why, Log} = failure(C, R, T),
        ?event(bridge, {skipped, Key, Log}),
        St#{ skipped := (maps:get(skipped, St))#{ Key => Why } }
    end.

item_id(#{ <<"id">> := Id }) when is_binary(Id) -> Id;
item_id(#{ <<"id">> := Id }) when is_integer(Id) -> integer_to_binary(Id);
item_id(_) -> <<"?">>.

%% What this pass wants sent, whether or not it is due: the pass's work, and
%% (for root certificates) the journals it keeps.
planned(Key, St) -> St#{ planned => [Key | maps:get(planned, St, [])] }.

%% Send a root message at most once per RESEND_MS per key: PUSD is
%% idempotent, but every message is a slot. A lane message: `once_lane/5'.
once(Key, St0 = #{ sent := Sent }, Fun) ->
    St = planned(Key, St0),
    Now = os:system_time(millisecond),
    Cfg = maps:get(cfg, St),
    Resend = resend_ms(Cfg),
    case Now - maps:get(Key, Sent, 0) < Resend of
        true -> St;
        false ->
            case Fun() of
                {ok, _} -> St#{ sent := Sent#{ Key => Now } };
                Other -> error({send_failed, Other})
            end
    end.

resend_ms(Cfg) ->
    case maps:get(<<"scheduler-device">>, Cfg, <<"scheduler@1.0">>) of
        <<"arweave-scheduler@1.0">> ->
            cfg_ms(Cfg, <<"arweave-resend-ms">>, ?ARWEAVE_RESEND_MS);
        _ -> ?RESEND_MS
    end.

%%% Signatures ----------------------------------------------------------------

%% @doc This node's signature over one withdrawal's release on its chain, as
%% 0x-hex. The chain's withdrawal id carries PUSD's namespace in the high word.
withdrawal_signature(W, Epoch, Cfg, Keys, Namespace) ->
    Chain = maps:get(<<"chain">>, W),
    C = maps:get(Chain, Cfg),
    Root = maps:get(<<"pusd">>, Cfg),
    Id = (Namespace bsl 32) bor hb_util:int(maps:get(<<"id">>, W)),
    Token = maps:get(<<"token">>, W),
    To = maps:get(<<"to">>, W),
    Amount = maps:get(<<"amount">>, W),
    Sig = case Chain of
        <<"base">> ->
            dev_bridge_attestor_sign:base_sign(
                dev_bridge_attestor_sign:base_release(hb_util:int(maps:get(<<"chain-id">>, C)),
                    maps:get(<<"contract">>, C), Root, Epoch, Id, Token, To, Amount),
                maps:get(base, Keys));
        <<"solana">> ->
            dev_bridge_attestor_sign:ed25519_sign(
                dev_bridge_attestor_sign:solana_release(maps:get(<<"program">>, C),
                    Root, Epoch, Id, Token, To, Amount),
                maps:get(solana, Keys));
        <<"sui">> ->
            dev_bridge_attestor_sign:ed25519_sign(
                dev_bridge_attestor_sign:sui_release(maps:get(<<"bridge">>, C),
                    Root, Epoch, Id, Token, To, Amount),
                maps:get(sui, Keys))
    end,
    <<"0x", (dev_bridge_attestor_sign:hex(Sig))/binary>>.

%% @doc The membership proposal's frozen epochs, which must describe the one
%% transition every chain contract accepts.
proposal_epochs(P) ->
    Prior = hb_util:int(maps:get(<<"priorEpoch">>, P)),
    Current = hb_util:int(maps:get(<<"currentEpoch">>, P)),
    New = hb_util:int(maps:get(<<"newEpoch">>, P)),
    case Prior =:= Current andalso New =:= Current + 1 of
        true -> {Current, New};
        false -> error({bad_proposal_epochs, Prior, Current, New})
    end.

%% @doc A migration preserves the current custodian epoch.
migration_epoch(P) ->
    Prior = hb_util:int(maps:get(<<"priorEpoch">>, P)),
    Current = hb_util:int(maps:get(<<"currentEpoch">>, P)),
    New = hb_util:int(maps:get(<<"newEpoch">>, P)),
    case Prior =:= Current andalso New =:= Current of
        true -> Current;
        false -> error({bad_migration_epochs, Prior, Current, New})
    end.

%% @doc The administration proposal's frozen current epoch.
admin_epoch(P) ->
    Prior = hb_util:int(maps:get(<<"priorEpoch">>, P)),
    Current = hb_util:int(maps:get(<<"currentEpoch">>, P)),
    New = hb_util:int(maps:get(<<"newEpoch">>, P)),
    Epoch = hb_util:int(maps:get(<<"epoch">>, P)),
    case Prior =:= Current andalso Current =:= New andalso New =:= Epoch of
        true -> Epoch;
        false -> error({bad_admin_epochs, Prior, Current, New, Epoch})
    end.

%% @doc Chain signatures carried by a majority-controlled administration vote.
%% Each binds the admin nonce the root froze for that chain (`admin.nonces'):
%% the chain accepts exactly its current nonce, once. A chain the decision
%% names no nonce for is never signed.
admin_vote_tags(P, Cfg, Keys) ->
    Id = integer_to_binary(hb_util:int(maps:get(<<"id">>, P))),
    Epoch = admin_epoch(P),
    EpochText = integer_to_binary(Epoch),
    Base = #{ <<"action">> => <<"Attestor-Vote">>, <<"proposalid">> => Id,
        <<"currentepoch">> => EpochText, <<"newepoch">> => EpochText },
    Admin = maps:get(<<"admin">>, P, #{}),
    case maps:get(<<"op">>, P) of
        <<"add-token">> ->
            Chain = maps:get(<<"chain">>, Admin),
            maps:merge(Base, admin_chain_signature(Chain, maps:get(<<"token">>, Admin),
                Epoch, admin_nonce(Admin, Chain), Cfg, Keys, 1));
        <<"unpause">> ->
            lists:foldl(fun(Chain, Acc) ->
                maps:merge(Acc, admin_chain_signature(Chain, zero_token(Chain),
                    Epoch, admin_nonce(Admin, Chain), Cfg, Keys, 2))
            end, Base, [C || C <- [<<"base">>, <<"solana">>, <<"sui">>],
                maps:is_key(C, maps:get(<<"nonces">>, Admin, #{}))]);
        _ -> Base
    end.

%% @doc The admin nonce the decision binds for `Chain': a whole number, or none.
admin_nonce(Admin, Chain) ->
    case maps:get(Chain, maps:get(<<"nonces">>, Admin, #{}), none) of
        N when is_integer(N), N >= 0 -> N;
        N -> error({bad_admin_nonce, Chain, N})
    end.

admin_chain_signature(<<"base">>, Token, Epoch, Nonce, Cfg, Keys, Action) ->
    C = maps:get(<<"base">>, Cfg),
    Root = maps:get(<<"pusd">>, Cfg),
    Sig = dev_bridge_attestor_sign:base_sign(
        dev_bridge_attestor_sign:base_admin(
            hb_util:int(maps:get(<<"chain-id">>, C)), maps:get(<<"contract">>, C),
            Root, Epoch, Nonce, Action, Token, true),
        maps:get(base, Keys)
    ),
    #{ <<"basesig">> => signature_hex(Sig) };
admin_chain_signature(<<"solana">>, Token, Epoch, Nonce, Cfg, Keys, Action) ->
    C = maps:get(<<"solana">>, Cfg),
    Root = maps:get(<<"pusd">>, Cfg),
    Sig = dev_bridge_attestor_sign:ed25519_sign(
        dev_bridge_attestor_sign:solana_admin(
            maps:get(<<"program">>, C), Root, Epoch, Nonce, Action, Token, true),
        maps:get(solana, Keys)
    ),
    #{ <<"solanasig">> => signature_hex(Sig) };
admin_chain_signature(<<"sui">>, Token, Epoch, Nonce, Cfg, Keys, Action) ->
    C = maps:get(<<"sui">>, Cfg),
    Root = maps:get(<<"pusd">>, Cfg),
    Sig = dev_bridge_attestor_sign:ed25519_sign(
        dev_bridge_attestor_sign:sui_admin(
            maps:get(<<"bridge">>, C), Root, Epoch, Nonce, Action, Token, true),
        maps:get(sui, Keys)
    ),
    #{ <<"suisig">> => signature_hex(Sig) }.

signature_hex(Sig) ->
    <<"0x", (dev_bridge_attestor_sign:hex(Sig))/binary>>.

zero_token(<<"base">>) -> <<"0x0000000000000000000000000000000000000000">>;
zero_token(<<"solana">>) -> <<"11111111111111111111111111111111">>;
zero_token(<<"sui">>) -> <<>>.

%% @doc This node's signature, per chain it runs, over an applied change: the
%% chain authorisation for the proposal's whole set at its epochs, for a
%% migration's exact old-root to successor transition, or for an
%% administration action. A chain this node does not run is left out.
proposal_signatures(#{ <<"kind">> := <<"admin">> } = P, Cfg, Keys) ->
    Tags = try admin_vote_tags(P, Cfg, Keys) catch _:_ -> #{} end,
    maps:from_list([{Chain, V} || {K, Chain} <- [{<<"basesig">>, <<"base">>},
        {<<"solanasig">>, <<"solana">>}, {<<"suisig">>, <<"sui">>}], V <- [maps:get(K, Tags, none)], V =/= none]);
proposal_signatures(#{ <<"op">> := <<"migrate">> } = P, Cfg, Keys) ->
    Epoch = migration_epoch(P),
    Root = maps:get(<<"pusd">>, Cfg),
    Successor = maps:get(<<"successor">>, P),
    per_chain(Cfg, #{
        <<"base">> => fun(B) -> dev_bridge_attestor_sign:base_sign(
            dev_bridge_attestor_sign:base_root(hb_util:int(maps:get(<<"chain-id">>, B)),
                maps:get(<<"contract">>, B), Epoch, Root, Successor), maps:get(base, Keys)) end,
        <<"solana">> => fun(Sol) -> dev_bridge_attestor_sign:ed25519_sign(
            dev_bridge_attestor_sign:solana_root(maps:get(<<"program">>, Sol),
                Epoch, Root, Successor), maps:get(solana, Keys)) end,
        <<"sui">> => fun(Sui) -> dev_bridge_attestor_sign:ed25519_sign(
            dev_bridge_attestor_sign:sui_root(maps:get(<<"bridge">>, Sui),
                Epoch, Root, Successor), maps:get(sui, Keys)) end});
proposal_signatures(P, Cfg, Keys) ->
    Set = maps:get(<<"set">>, P),
    {CurrentEpoch, NewEpoch} = proposal_epochs(P),
    Root = maps:get(<<"pusd">>, Cfg),
    Field = fun(K) -> [maps:get(K, M) || M <- Set] end,
    per_chain(Cfg, #{
        <<"base">> => fun(B) -> dev_bridge_attestor_sign:base_sign(
            dev_bridge_attestor_sign:base_attestors(hb_util:int(maps:get(<<"chain-id">>, B)),
                maps:get(<<"contract">>, B), Root, CurrentEpoch, NewEpoch,
                Field(<<"base">>)), maps:get(base, Keys)) end,
        <<"solana">> => fun(Sol) -> dev_bridge_attestor_sign:ed25519_sign(
            dev_bridge_attestor_sign:solana_attestors(maps:get(<<"program">>, Sol),
                Root, CurrentEpoch, NewEpoch, Field(<<"solana">>)), maps:get(solana, Keys)) end,
        <<"sui">> => fun(Sui) -> dev_bridge_attestor_sign:ed25519_sign(
            dev_bridge_attestor_sign:sui_attestors(maps:get(<<"bridge">>, Sui),
                Root, CurrentEpoch, NewEpoch, Field(<<"sui">>)), maps:get(sui, Keys)) end}).

per_chain(Cfg, Signers) ->
    maps:from_list([{Chain, <<"0x", (dev_bridge_attestor_sign:hex(Sig))/binary>>}
        || {Chain, Sign} <- maps:to_list(Signers), C <- [maps:get(Chain, Cfg, none)], C =/= none,
        Sig <- [try Sign(C) catch _:_ -> skip end], Sig =/= skip]).

%%% Succession ----------------------------------------------------------------

%% Move to the successor if it checks out; otherwise stay, say why, and keep
%% attesting here (this PUSD still owes its pending withdrawals).
follow(Succ, Info, View, St = #{ cfg := Cfg }) ->
    Here = maps:get(<<"pusd">>, Cfg),
    Next = case view(Succ, St) of
        {ok, SuccView, _} -> key(<<"bridgeinfo">>, SuccView);
        {not_yet, _} -> #{}
    end,
    case successor_ok(Info, Next, Here) of
        true ->
            Cfg2 = Cfg#{ <<"pusd">> => Succ },
            save_follow(Cfg2),
            ?event(bridge, {followed, {from, Here}, {to, Succ}}),
            St#{ cfg := Cfg2, deposits := #{}, releases := #{}, sent := #{}, lane_sent => #{},
                namespace := 0,
                last_pass := os:system_time(millisecond), last_error := null };
        {false, Why} ->
            St2 = attest(Info, View, St),
            St2#{ last_error := <<"not following ", Succ/binary, ": ", Why/binary>> }
    end.

%% @doc Does `Next' (the successor's bridgeinfo) carry on from `Info' (the
%% bridgeinfo of `Here')? It must name `Here' back and hold the same members,
%% keys and epoch: the set that voted to move is the set that arrives.
successor_ok(Info, Next, Here) ->
    Members = fun(I) ->
        [[maps:get(K, M, <<>>) || K <- [<<"ao">>, <<"base">>, <<"solana">>, <<"sui">>]]
            || M <- maps:get(<<"attestors">>, I, [])]
    end,
    Epoch = fun(I) -> hb_util:int(maps:get(<<"epoch">>, I, -1)) end,
    case {Next =:= #{}, maps:get(<<"predecessor">>, Next, <<>>) =:= Here,
            Members(Next) =:= Members(Info), Epoch(Next) =:= Epoch(Info)} of
        {true, _, _, _} -> {false, <<"its bridgeinfo cannot be read">>};
        {_, false, _, _} -> {false, <<"it does not name this PUSD">>};
        {_, _, false, _} -> {false, <<"its set differs">>};
        {_, _, _, false} -> {false, <<"its epoch differs">>};
        _ -> true
    end.

follow_file(Cfg) -> maps:get(<<"follow-file">>, Cfg, <<"bridge-follow.json">>).

%% Each chain's `rpc-file', read into its `rpc' in the loop's own state only:
%% the node message keeps the path, never the URL. An unreadable file stops
%% the loop at start.
rpc_files(Cfg) ->
    maps:map(
        fun(_Chain, #{ <<"rpc-file">> := File } = C) ->
                {ok, Url} = file:read_file(File),
                C#{ <<"rpc">> => string:trim(Url) };
           (_Key, Value) -> Value
        end,
        Cfg
    ).

%% The configured PUSD, or where the node has followed it to since.
load_follow(Cfg) ->
    Genesis = maps:get(<<"pusd">>, Cfg),
    case file:read_file(follow_file(Cfg)) of
        {ok, Bin} ->
            case catch hb_json:decode(Bin) of
                #{ <<"genesis">> := Genesis, <<"pusd">> := Pusd } -> Cfg#{ <<"pusd">> => Pusd,
                    <<"genesis">> => Genesis };
                _ -> Cfg#{ <<"genesis">> => Genesis }
            end;
        _ -> Cfg#{ <<"genesis">> => Genesis }
    end.

save_follow(Cfg) ->
    File = follow_file(Cfg),
    Tmp = <<File/binary, ".tmp">>,
    ok = file:write_file(Tmp, hb_json:encode(#{ <<"genesis">> => maps:get(<<"genesis">>, Cfg),
        <<"pusd">> => maps:get(<<"pusd">>, Cfg) })),
    ok = file:rename(Tmp, File).

%%% AO ------------------------------------------------------------------------

%% Commit with the node's wallet and post to PUSD's scheduler, as any wallet
%% client does. What becomes of it, the node learns from its replica.
send(Tags, #{ cfg := Cfg, opts := Opts }) ->
    Pusd = maps:get(<<"pusd">>, Cfg),
    send_at(Pusd, maps:get(<<"scheduler-url">>, Cfg), Tags,
        #{ cfg => Cfg, opts => Opts }).

send_at(Process, Node, Tags, #{ cfg := Cfg, opts := Opts }) ->
    Res = case maps:get(<<"scheduler-device">>, Cfg, <<"scheduler@1.0">>) of
        <<"arweave-scheduler@1.0">> -> send_l1(Process, Tags, Opts);
        _ -> post_scheduled(Process, Node, Tags, Opts)
    end,
    ?event(bridge, {sent, maps:get(<<"action">>, Tags), Res}),
    Res.

%% A fast ledger is scheduled by its own node (`scheduler@1.0'), whatever
%% device orders the root: an L1 transaction addressed to it is never read.
send_lane(Ledger, Node, Tags, #{ opts := Opts }) ->
    Res = post_scheduled(Ledger, Node, Tags, Opts),
    ?event(bridge, {sent, maps:get(<<"action">>, Tags), Res}),
    Res.

post_scheduled(Process, Node, Tags, Opts) ->
    % `subject: self' or the local scheduler schedules the request body.
    Signed = hb_message:commit(Tags#{ <<"target">> => Process,
        <<"type">> => <<"Message">>, <<"subject">> => <<"self">> },
        Opts, <<"httpsig@1.0">>),
    hb_http:post(Node, <<"/", Process/binary, "~process@1.0/schedule">>, Signed, Opts).

%% An Arweave-scheduled process accepts only a signed, data-free L1 transaction
%% header. `Assign-To' routes it without paying the one-time native-recipient
%% premium for a process id that can never own a private key.
send_l1(Process, Tags, Opts) ->
    maybe
        {ok, Price0} ?= hb_ao:resolve(
            #{ <<"device">> => <<"arweave@2.9">> },
            #{ <<"path">> => <<"/price">>, <<"size">> => 0 },
            Opts
        ),
        {ok, Anchor} ?= hb_ao:resolve(
            #{ <<"device">> => <<"arweave@2.9">> },
            #{ <<"path">> => <<"/tx_anchor">> },
            Opts
        ),
        Wallet = hb_opts:get(priv_wallet, no_viable_wallet, Opts),
        Unsigned = l1_unsigned(Process, Tags),
        Signed = ar_tx:normalize(ar_tx:sign(
            Unsigned#tx{ anchor = Anchor, reward = hb_util:int(Price0) },
            Wallet
        )),
        Committed = hb_message:convert(
            Signed, <<"structured@1.0">>, <<"tx@1.0">>, Opts
        ),
        hb_ao:resolve(
            #{ <<"device">> => <<"arweave@2.9">> },
            Committed#{ <<"path">> => <<"tx">>, <<"method">> => <<"POST">> },
            Opts
        )
    end.

l1_unsigned(Process, Tags) ->
    AppTags = [{K, hb_util:bin(V)} || {K, V} <- lists:sort(maps:to_list(Tags))],
    ar_tx:normalize(#tx{
        format = 2,
        data = <<>>,
        data_size = 0,
        tags = [{<<"Assign-To">>, Process}, {<<"Type">>, <<"Message">>} | AppTags]
    }).

%% PUSD (`Pusd', the configured one or a successor) as this node computed it:
%% `{ok, View, Replica}' with the replica's slot and where it stopped, if it
%% did; `{not_yet, Why}' while no slot has verified.
view(Pusd, St = #{ cfg := Cfg, opts := Opts }) ->
    Dir = hb_util:bin(maps:get(<<"replica-dir">>, Cfg, <<"bridge-replica">>)),
    case lib_bridge_replica:view(Pusd, maps:get(<<"scheduler-url">>, Cfg),
            replica_args(Opts, Dir, St)) of
        {ok, State, ROpts, Replica} -> {ok, {State, ROpts}, Replica};
        {not_yet, Why} -> {not_yet, Why}
    end.

lane_view(Ledger, Node, St = #{ cfg := Cfg, opts := Opts }) ->
    BaseDir = hb_util:bin(maps:get(<<"replica-dir">>, Cfg, <<"bridge-replica">>)),
    Dir = <<BaseDir/binary, "/lane-", Ledger/binary>>,
    case lib_bridge_replica:view(Ledger, Node, replica_args(Opts, Dir, St)) of
        {ok, State, ROpts, Replica} -> {ok, {State, ROpts}, Replica};
        {not_yet, Why} -> {not_yet, Why}
    end.

%% A replica is brought forward only until this pass's deadline (`pass/1').
replica_args(Opts, Dir, St) ->
    #{ opts => Opts, dir => Dir, deadline => maps:get(replica_deadline, St, infinity) }.

%% One key of a view, as decoded JSON; #{} when absent.
key(Key, {State, ROpts}) -> json_value(hb_ao:get(Key, State, not_found, ROpts)).

%% A key of PUSD's state as decoded JSON: PUSD keeps its tables as JSON text.
json_value(V) when is_map(V); is_list(V) -> V;
json_value(Bin) when is_binary(Bin) ->
    case catch hb_json:decode(Bin) of
        V when is_map(V); is_list(V) -> V;
        _ -> #{}
    end;
json_value(_) -> #{}.

%% @doc Has PUSD minted `<chain>:<nonce>'? Its published watermark says.
minted(Info, Chain, Nonce) ->
    P = maps:get(Chain, maps:get(<<"processed">>, Info, #{}), #{}),
    Nonce =< hb_util:int(maps:get(<<"floor">>, P, 0))
        orelse lists:member(Nonce, [hb_util:int(N) || N <- maps:get(<<"above">>, P, [])]).

deposit_id(Chain, N) -> <<Chain/binary, ":", (integer_to_binary(N))/binary>>.

%% A chain withdrawal id is PUSD's only if its high word is PUSD's namespace,
%% which PUSD publishes in `bridgeinfo'.
local_withdrawal(ChainId, #{ namespace := Ns }) ->
    case ChainId bsr 32 of
        Ns -> integer_to_binary(ChainId band 16#FFFFFFFF);
        _ -> false
    end.

%%% Keys and state on disk ----------------------------------------------------

%% The chain keys and the committee's BLS key, made on first start: hex
%% 32-byte secrets, and the BLS public key beside its secret. A key file
%% from before the BLS key gains one, written once and never replaced: a
%% node's registered BLS key is as permanent as its chain keys. The file is
%% owner-only before a secret byte is in it, and no endpoint returns a secret.
load_keys(File) ->
    case file:read_file(File) of
        {ok, Bin} ->
            K = hb_json:decode(Bin),
            Keys = #{ base => unhex(maps:get(<<"base">>, K)), solana => unhex(maps:get(<<"solana">>, K)),
               sui => unhex(maps:get(<<"sui">>, K)) },
            case {maps:find(<<"bls">>, K), maps:find(<<"bls-public">>, K)} of
                {{ok, Secret}, {ok, Public}} -> Keys#{ bls => {unhex(Secret), unhex(Public)} };
                {error, error} ->
                    WithBls = Keys#{ bls => new_bls_key() },
                    write_keys(File, WithBls),
                    WithBls;
                _ -> error(bls_key_file_is_partial)
            end;
        {error, enoent} ->
            K = #{ base => crypto:strong_rand_bytes(32), solana => crypto:strong_rand_bytes(32),
                   sui => crypto:strong_rand_bytes(32), bls => new_bls_key() },
            write_keys(File, K),
            K
    end.

new_bls_key() ->
    {Secret, Public} = blst_nif:keygen(crypto:strong_rand_bytes(32)),
    {Secret, Public}.

write_keys(File, K) ->
    {Secret, Public} = maps:get(bls, K),
    Fields = [{<<"base">>, maps:get(base, K)}, {<<"solana">>, maps:get(solana, K)},
        {<<"sui">>, maps:get(sui, K)}, {<<"bls">>, Secret}, {<<"bls-public">>, Public}],
    Tmp = <<(hb_util:bin(File))/binary, ".tmp">>,
    ok = file:write_file(Tmp, <<>>),
    ok = file:change_mode(Tmp, 8#600),
    ok = file:write_file(Tmp, hb_json:encode(maps:from_list(
        [{N, dev_bridge_attestor_sign:hex(V)} || {N, V} <- Fields])), [raw, binary, sync]),
    ok = file:rename(Tmp, File).

unhex(<<"0x", H/binary>>) -> dev_bridge_attestor_sign:unhex(H);
unhex(H) -> dev_bridge_attestor_sign:unhex(H).

public_keys(#{ me := Me, keys := K }) ->
    #{
        <<"ao">> => Me,
        <<"base">> => dev_bridge_attestor_sign:base_address(maps:get(base, K)),
        <<"solana">> => dev_bridge_attestor_sign:base58_encode(dev_bridge_attestor_sign:ed25519_public(maps:get(solana, K))),
        <<"sui">> => <<"0x", (dev_bridge_attestor_sign:hex(dev_bridge_attestor_sign:ed25519_public(maps:get(sui, K))))/binary>>,
        <<"bls">> => <<"0x", (dev_bridge_attestor_sign:hex(element(2, maps:get(bls, K))))/binary>>,
        <<"blsPop">> => bls_possession(Me, maps:get(bls, K))
    }.

%% @doc This node's proof of possession of its BLS key, for its registration.
bls_possession(Me, {Secret, Public}) ->
    <<"0x", (dev_bridge_attestor_sign:hex(blst_nif:sign(Secret,
        lib_bridge_bls:possession_bytes(Me, Public), lib_bridge_bls:pop_dst())))/binary>>.

%% Cursors, deposits and releases. A file holding only cursors (the old shape)
%% loads with nothing waiting.
load_state(Cfg) ->
    case file:read_file(maps:get(<<"state-file">>, Cfg, <<"bridge-state.json">>)) of
        {ok, Bin} ->
            case hb_json:decode(Bin) of
                #{ <<"cursors">> := C } = S ->
                    {C, events_in(maps:get(<<"deposits">>, S, #{})),
                        events_in(maps:get(<<"releases">>, S, #{}))};
                C -> {C, #{}, #{}}
            end;
        _ -> {#{}, #{}, #{}}
    end.

save_state(Cfg, #{ cursors := C, deposits := D, releases := R }) ->
    File = maps:get(<<"state-file">>, Cfg, <<"bridge-state.json">>),
    Tmp = <<File/binary, ".tmp">>,
    ok = file:write_file(Tmp, hb_json:encode(#{ <<"cursors">> => C,
        <<"deposits">> => events_out(D), <<"releases">> => events_out(R) })),
    ok = file:rename(Tmp, File).

%% An event is a map with atom keys and `kind' an atom; on disk, all binaries.
events_out(M) ->
    maps:map(fun(_, E) -> maps:fold(fun(K, V, A) -> A#{ atom_to_binary(K) =>
        case is_atom(V) of true -> atom_to_binary(V); false -> V end } end, #{}, E) end, M).

events_in(M) ->
    maps:map(fun(_, E) -> maps:fold(fun
        (<<"kind">>, V, A) -> A#{ kind => binary_to_existing_atom(V) };
        (K, V, A) -> A#{ binary_to_existing_atom(K) => V }
    end, #{}, E) end, M).

%% Only the host of each RPC: the path or query may carry its key.
rpc_hosts(Cfg) ->
    Host = fun(Url) ->
        case catch uri_string:parse(Url) of
            #{ host := H } -> H;
            _ -> null
        end
    end,
    Rpc = fun(Chain, Key, Default) ->
        case maps:get(Chain, Cfg, undefined) of
            C when is_map(C) -> [{Chain, Host(maps:get(Key, C, Default))}];
            _ -> []
        end
    end,
    maps:from_list(Rpc(<<"base">>, <<"rpc">>, null) ++ Rpc(<<"solana">>, <<"rpc">>, null)
        ++ Rpc(<<"sui">>, <<"graphql">>, <<"https://graphql.mainnet.sui.io/graphql">>)
        ++ [{<<"scheduler-url">>, Host(N)} || N <- [maps:get(<<"scheduler-url">>, Cfg, undefined)],
            N =/= undefined]).

status_view(St) ->
    #{
        <<"ao">> => maps:get(me, St),
        <<"pusd">> => maps:get(<<"pusd">>, maps:get(cfg, St)),
        <<"member">> => maps:get(member, St),
        <<"cursors">> => maps:get(cursors, St),
        <<"waiting-deposits">> => maps:size(maps:get(deposits, St)),
        <<"waiting-acks">> => maps:size(maps:get(releases, St)),
        <<"last-pass">> => maps:get(last_pass, St),
        <<"last-error">> => maps:get(last_error, St),
        <<"root-publication-running">> => maps:is_key(root_publication, St),
        <<"root-publication-error">> => maps:get(root_publication_error, St, null),
        <<"replica">> => maps:get(replica, St, null),
        <<"skipped">> => [#{ <<"item">> => K, <<"reason">> => V }
            || {K, V} <- lists:sort(maps:to_list(maps:get(skipped, St, #{})))],
        <<"rpcs">> => rpc_hosts(maps:get(cfg, St))
    }.

%%% Tests ---------------------------------------------------------------------

rpc_files_test() ->
    File = <<"/tmp/bridge-rpc-files-test.txt">>,
    ok = file:write_file(File, <<"https://rpc.example/v2/KEY
">>),
    Cfg = rpc_files(#{ <<"pusd">> => <<"p">>,
        <<"base">> => #{ <<"rpc-file">> => File, <<"chain-id">> => 8453 },
        <<"sui">> => #{ <<"package">> => <<"x">> } }),
    ?assertEqual(<<"https://rpc.example/v2/KEY">>, maps:get(<<"rpc">>, maps:get(<<"base">>, Cfg))),
    ?assertEqual(#{ <<"package">> => <<"x">> }, maps:get(<<"sui">>, Cfg)),
    ?assertEqual(<<"p">>, maps:get(<<"pusd">>, Cfg)).

%% A backlog is certified oldest first, a bounded number per pass, each with
%% the lane's lock time; settled and ineligible moves are skipped first.
move_root_plans_are_oldest_first_and_bounded_test() ->
    Lane = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Lane2 = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Holder = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Row = fun(Id) -> #{<<"id">> => integer_to_binary(Id), <<"status">> => <<"pending">>,
        <<"source">> => Lane, <<"destination">> => Lane2, <<"account">> => Holder,
        <<"quantity">> => <<"1">>, <<"at">> => 1794768759000 + Id} end,
    Allowed = #{Lane => #{}, Lane2 => #{}},
    Backlog = [Row(Id) || Id <- lists:reverse(lists:seq(1, 300))],
    Settled = [#{<<"key">> => <<Lane/binary, "|1">>}],
    Plans = move_root_plans(7, Lane, [#{<<"id">> => <<"x">>} | Backlog], Settled, Allowed),
    ?assertEqual(?MOVE_PLAN_LIMIT, length(Plans)),
    Ids = [maps:get(<<"move-id">>, T) || {root, _, T} <- Plans],
    ?assertEqual([integer_to_binary(I) || I <- lists:seq(2, ?MOVE_PLAN_LIMIT + 1)], Ids),
    {root, Key, First} = hd(Plans),
    ?assertEqual(<<"ledger-move-root:", Lane/binary, "|2">>, Key),
    ?assertEqual(<<"1794768759002">>, maps:get(<<"move-at">>, First)),
    % A row without a lock time plans as before, without one.
    [{root, _, Bare}] = move_root_plans(7, Lane, [maps:remove(<<"at">>, Row(5))], [], Allowed),
    ?assertNot(maps:is_key(<<"move-at">>, Bare)).

next_interval_test() ->
    Cfg = #{ <<"interval">> => 15000, <<"fast-interval">> => 1000 },
    ?assertEqual(1000, next_interval(Cfg, 2000, 1999)),
    ?assertEqual(15000, next_interval(Cfg, 2000, 2000)),
    ?assertEqual(5000, next_interval(#{}, 0, 1)).

resend_interval_test() ->
    ?assertEqual(?RESEND_MS, resend_ms(#{})),
    ?assertEqual(?ARWEAVE_RESEND_MS,
        resend_ms(#{ <<"scheduler-device">> => <<"arweave-scheduler@1.0">> })),
    ?assertEqual(900000, resend_ms(#{
        <<"scheduler-device">> => <<"arweave-scheduler@1.0">>,
        <<"arweave-resend-ms">> => 900000
    })).

%% A nudge brings one idle pass forward; only a pass that finds new work
%% makes the node fast. A stream of nudges costs at most one extra pass per
%% timed pass, and none at all while fast.
nudge_test() ->
    Cfg = #{ <<"interval">> => 15000, <<"fast-window">> => 100000 },
    St0 = #{ cfg => Cfg, nudge => ready, fast_until => 0 },
    {ok, St1} = nudge_accept(1000, St0),
    ?assertMatch(#{ nudge := pending }, St1),
    % Until that pass runs, more nudges change nothing.
    ?assertEqual(ignore, nudge_accept(1001, St1)),
    % The nudged pass found nothing: no fast mode, and nudges wait for the
    % next timed pass.
    St2 = pass_done(2000, St1#{ found_work => false }),
    ?assertMatch(#{ nudge := spent, fast_until := 0 }, St2),
    ?assertEqual(15000, next_interval(Cfg, 0, 2000)),
    ?assertEqual(ignore, nudge_accept(3000, St2)),
    St3 = pass_done(17000, St2#{ found_work => false }),
    ?assertMatch(#{ nudge := ready, fast_until := 0 }, St3),
    % A nudged pass that finds work arms fast mode for one window.
    {ok, St4} = nudge_accept(18000, St3),
    St5 = pass_done(19000, St4#{ found_work => true }),
    ?assertMatch(#{ nudge := ready, fast_until := 119000 }, St5),
    ?assertEqual(1000, next_interval(Cfg#{ <<"fast-interval">> => 1000 }, 119000, 20000)),
    % While fast, a nudge has nothing to bring forward and arms nothing.
    ?assertEqual(ignore, nudge_accept(20000, St5)),
    % Fast mode lasts only while passes keep finding new work.
    St6 = pass_done(21000, St5#{ found_work => false }),
    ?assertMatch(#{ fast_until := 119000 }, St6),
    ?assertMatch(#{ fast_until := 122000 }, pass_done(22000, St6#{ found_work => true })),
    % A timed pass with work also arms it; the nudge stays ready.
    ?assertMatch(#{ nudge := ready, fast_until := 300000 },
        pass_done(200000, St3#{ found_work => true })).

%% A replica the budget cut short keeps the loop fast; one stopped on a slot
%% it cannot verify does not, or it would pass hot forever.
replica_behind_test() ->
    Now = erlang:monotonic_time(millisecond),
    Past = #{ replica_deadline => Now - 1 },
    Future = #{ replica_deadline => Now + 60000 },
    ?assertNot(replica_cut(null, Past)),
    ?assert(replica_cut(<<"catching up">>, Past)),
    ?assertNot(replica_cut(<<"did not verify at slot 9">>, Future)),
    ?assertNot(replica_cut(<<"catching up">>, #{})),
    % Once behind, a later replica at its head does not clear it.
    St = replica_behind(null, replica_behind(<<"catching up">>, Past)),
    ?assertMatch(#{ replicas_behind := true }, St),
    Cfg = #{ <<"fast-window">> => 100000 },
    Base = #{ cfg => Cfg, nudge => ready, fast_until => 0, found_work => false },
    ?assertMatch(#{ fast_until := 101000 }, pass_done(1000, Base#{ replicas_behind => true })),
    ?assertMatch(#{ fast_until := 0 }, pass_done(1000, Base#{ replicas_behind => false })).

%% The replica budget is fresh for the lanes, whatever the pass spent before.
replica_budget_test() ->
    St = replica_budget(#{ cfg => #{ <<"replica-budget-ms">> => 20000 },
        replica_deadline => 0 }),
    Left = maps:get(replica_deadline, St) - erlang:monotonic_time(millisecond),
    ?assert(Left > 19000 andalso Left =< 20000).

%% Base is read in windows up to the head, at most `log-windows' a pass.
scan_base_windows_test() ->
    Self = self(),
    Scan = fun(From, To) -> Self ! {window, From, To}, {ok, [From]} end,
    C = #{ <<"log-range">> => 1000, <<"log-windows">> => 3 },
    % 2,500 blocks behind: three windows reach the head in one pass.
    ?assertEqual({ok, [1001, 2001, 3001], 3500}, scan_base_with(C, 1000, 3500, Scan)),
    ?assertEqual([{1001, 2000}, {2001, 3000}, {3001, 3500}], windows_read()),
    % Further behind than the cap: stop after three, the next pass resumes.
    ?assertEqual({ok, [1001, 2001, 3001], 4000}, scan_base_with(C, 1000, 9000, Scan)),
    ?assertEqual(3, length(windows_read())),
    % At the head: nothing read, the cursor stays.
    ?assertEqual({ok, [], 9000}, scan_base_with(C, 9000, 9000, Scan)),
    ?assertEqual([], windows_read()),
    % The first window failing is the scan failing.
    ?assertEqual({error, rpc}, scan_base_with(C, 1000, 9000, fun(_, _) -> {error, rpc} end)),
    % A later window failing keeps what was read, cursor at its end.
    Later = fun(From, _To) when From > 2000 -> {error, rpc};
               (From, _To) -> {ok, [From]} end,
    ?assertEqual({ok, [1001], 2000}, scan_base_with(C, 1000, 9000, Later)),
    % No cursor yet: from `from-block'.
    ?assertEqual({ok, [500, 1500, 2500], 3499},
        scan_base_with(C#{ <<"from-block">> => 500 }, undefined, 9000, fun(F, _) -> {ok, [F]} end)),
    % Unconfigured, a pass reads up to 50 windows of 2,000 blocks.
    ?assertEqual({ok, [], 100000}, scan_base_with(#{}, 0, 200000, fun(_, _) -> {ok, []} end)).

windows_read() ->
    receive {window, From, To} -> [{From, To} | windows_read()] after 0 -> [] end.

%% New work is a chain event or a key the last pass did not plan or sign;
%% the same plan again, however long it stays pending, is none.
found_work_test() ->
    Sigs = #{ withdrawal => #{ <<"5">> => <<"0xs">> }, proposal => #{} },
    First = found_work([], #{}, #{ planned => [<<"root-cert:1:mint:a">>], chain_sigs => Sigs }),
    ?assertMatch(#{ found_work := true }, First),
    Again = found_work([], First, #{ planned => [<<"root-cert:1:mint:a">>], chain_sigs => Sigs }),
    ?assertMatch(#{ found_work := false }, Again),
    ?assertMatch(#{ found_work := true }, found_work([#{ kind => deposit }], Again,
        #{ planned => [<<"root-cert:1:mint:a">>], chain_sigs => Sigs })),
    ?assertMatch(#{ found_work := true }, found_work([], Again,
        #{ planned => [<<"root-cert:1:mint:a">>],
            chain_sigs => Sigs#{ proposal => #{ <<"2">> => #{} } } })),
    ?assertMatch(#{ found_work := false }, found_work([], Again, #{ planned => [], chain_sigs => #{} })).

%% A root publication journal (and its `.tmp') is deleted once a complete
%% pass no longer plans its key; a planned key and the publication in
%% flight keep theirs, and a pass that skipped something deletes nothing.
root_journal_sweep_test() ->
    Dir = <<"/tmp/root-journal-sweep-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>>,
    ok = file:make_dir(Dir),
    Root = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Cfg = #{ <<"pusd">> => Root, <<"state-file">> => <<Dir/binary, "/state.json">> },
    J = fun(K) -> root_journal(Cfg, Root, K) end,
    Files = [J(<<"planned">>), J(<<"landed">>), <<(J(<<"landed">>))/binary, ".tmp">>,
        J(<<"flight">>), <<(J(<<"flight">>))/binary, ".tmp">>, <<Dir/binary, "/state.json">>,
        <<Dir/binary, "/keys.json">>],
    [ok = file:write_file(F, <<"x">>) || F <- Files],
    St = #{ cfg => Cfg, planned => [<<"planned">>, <<"once-key">>],
        root_publication => {self(), make_ref(), <<"flight">>} },
    sweep_root_journals(St#{ skipped => #{ <<"ledger:x">> => <<"down">> } }),
    ?assert(lists:all(fun filelib:is_regular/1, Files)),
    sweep_root_journals(St#{ skipped => #{} }),
    {Gone, Kept} = lists:partition(fun(F) -> binary:match(F, J(<<"landed">>)) =/= nomatch end, Files),
    ?assertEqual([], [F || F <- Gone, filelib:is_regular(F)]),
    ?assert(lists:all(fun filelib:is_regular/1, Kept)),
    % Nothing planned and nothing in flight: every journal goes, nothing else.
    sweep_root_journals(#{ cfg => Cfg, skipped => #{}, planned => [] }),
    ?assertEqual([<<Dir/binary, "/keys.json">>, <<Dir/binary, "/state.json">>],
        lists:sort([F || F <- Files, filelib:is_regular(F)])).

state_file_test() ->
    Dir = <<"/tmp/bridge-state-test">>,
    _ = file:make_dir(Dir),
    File = <<Dir/binary, "/state.json">>,
    Cfg = #{ <<"state-file">> => File },
    % The old shape: cursors alone.
    ok = file:write_file(File, hb_json:encode(#{ <<"base">> => 5 })),
    ?assertEqual({#{ <<"base">> => 5 }, #{}, #{}}, load_state(Cfg)),
    D = #{ <<"base:3">> => #{ kind => deposit, chain => <<"base">>, nonce => 3, token => <<"0xt">>,
        recipient => <<"r">>, amount => <<"10">>, tx => <<"0xa">> } },
    R = #{ <<"7">> => #{ kind => released, chain => <<"sui">>, id => 7, tx => <<"d">> } },
    save_state(Cfg, #{ cursors => #{ <<"base">> => 6 }, deposits => D, releases => R }),
    ?assertEqual({#{ <<"base">> => 6 }, D, R}, load_state(Cfg)).

key_file_mode_test() ->
    Dir = <<"/tmp/bridge-keys-test">>,
    _ = file:make_dir(Dir),
    File = <<Dir/binary, "/keys.json">>,
    _ = file:delete(File),
    K = load_keys(File),
    {ok, Info} = file:read_file_info(File),
    ?assertEqual(8#600, element(8, Info) band 8#777),
    ?assertEqual(K, load_keys(File)).

rpc_hosts_test() ->
    Cfg = #{ <<"scheduler-url">> => <<"https://hyperbeam.tylerw.ai">>,
        <<"base">> => #{ <<"rpc">> => <<"https://base-mainnet.g.alchemy.com/v2/SECRET">> },
        <<"solana">> => #{ <<"rpc">> => <<"https://solana-mainnet.g.alchemy.com/v2/SECRET?x=1">> },
        <<"sui">> => #{ <<"package">> => <<"0x1">> } },
    ?assertEqual(#{ <<"base">> => <<"base-mainnet.g.alchemy.com">>,
        <<"solana">> => <<"solana-mainnet.g.alchemy.com">>, <<"sui">> => <<"graphql.mainnet.sui.io">>,
        <<"scheduler-url">> => <<"hyperbeam.tylerw.ai">> }, rpc_hosts(Cfg)).

proposal_epochs_test() ->
    ?assertEqual({4, 5}, proposal_epochs(#{ <<"priorEpoch">> => 4,
        <<"currentEpoch">> => 4, <<"newEpoch">> => 5 })),
    ?assertError({bad_proposal_epochs, 3, 4, 5}, proposal_epochs(#{
        <<"priorEpoch">> => 3, <<"currentEpoch">> => 4, <<"newEpoch">> => 5 })),
    ?assertError({bad_proposal_epochs, 4, 4, 6}, proposal_epochs(#{
        <<"priorEpoch">> => 4, <<"currentEpoch">> => 4, <<"newEpoch">> => 6 })),
    ?assertEqual(4, migration_epoch(#{ <<"priorEpoch">> => 4,
        <<"currentEpoch">> => 4, <<"newEpoch">> => 4 })),
    ?assertError({bad_migration_epochs, 4, 4, 5}, migration_epoch(#{
        <<"priorEpoch">> => 4, <<"currentEpoch">> => 4, <<"newEpoch">> => 5 })).

successor_ok_test() ->
    Here = <<"here">>,
    Set = [#{ <<"ao">> => <<"a">>, <<"base">> => <<"0x1">>, <<"solana">> => <<"S">>, <<"sui">> => <<"0x2">>,
        <<"operator">> => <<"o">> }],
    Info = #{ <<"attestors">> => Set, <<"epoch">> => 3, <<"successor">> => <<"next">> },
    Next = #{ <<"attestors">> => Set, <<"epoch">> => 3, <<"predecessor">> => Here },
    ?assertEqual(true, successor_ok(Info, Next, Here)),
    ?assertMatch({false, _}, successor_ok(Info, #{}, Here)),
    ?assertMatch({false, _}, successor_ok(Info, Next#{ <<"predecessor">> => <<"other">> }, Here)),
    ?assertMatch({false, _}, successor_ok(Info, maps:remove(<<"predecessor">>, Next), Here)),
    ?assertMatch({false, _}, successor_ok(Info, Next#{ <<"epoch">> => 4 }, Here)),
    Other = [(hd(Set))#{ <<"sui">> => <<"0x3">> }],
    ?assertMatch({false, _}, successor_ok(Info, Next#{ <<"attestors">> => Other }, Here)),
    % An operator is not part of what the chains check.
    Moved = [(hd(Set))#{ <<"operator">> => <<"p">> }],
    ?assertEqual(true, successor_ok(Info, Next#{ <<"attestors">> => Moved }, Here)).

follow_file_test() ->
    Dir = <<"/tmp/bridge-follow-test">>,
    _ = file:make_dir(Dir),
    File = <<Dir/binary, "/follow.json">>,
    _ = file:delete(File),
    Cfg = #{ <<"pusd">> => <<"g">>, <<"follow-file">> => File },
    ?assertEqual(<<"g">>, maps:get(<<"pusd">>, load_follow(Cfg))),
    save_follow((load_follow(Cfg))#{ <<"pusd">> => <<"n">> }),
    ?assertEqual(<<"n">>, maps:get(<<"pusd">>, load_follow(Cfg))),
    % A different configured PUSD restarts the walk from there.
    ?assertEqual(<<"h">>, maps:get(<<"pusd">>, load_follow(Cfg#{ <<"pusd">> => <<"h">> }))).

json_value_test() ->
    Info = #{ <<"epoch">> => 2 },
    Text = hb_json:encode(Info),
    ?assertEqual(Info, json_value(Text)),
    ?assertEqual(Info, json_value(Info)),
    ?assertEqual(#{}, json_value(<<"not json">>)),
    ?assertEqual(#{}, json_value(not_found)).

minted_test() ->
    Info = #{ <<"processed">> => #{ <<"base">> => #{ <<"floor">> => 5, <<"above">> => [7, 9] } } },
    ?assert(minted(Info, <<"base">>, 5)),
    ?assert(minted(Info, <<"base">>, 7)),
    ?assertNot(minted(Info, <<"base">>, 6)),
    ?assertNot(minted(Info, <<"sui">>, 1)).

%% Config keys arrive lowercased; the root's ids are not. The ledger is still
%% found, under the root's spelling, and an unregistered one is not.
fast_ledgers_match_lowercased_config_test() ->
    L1 = <<"icWTtN3_yOktTnAQYRAbzU4cuqygSWlJFslxYWJyUlI">>,
    L2 = <<"6GKgqZqsE5V6_CsvCSk4VAcRbqr9bxmiPRsekXaHWwQ">>,
    Spec = #{ <<"node">> => <<"https://hyperbeam.tylerw.ai">> },
    Configured = #{ hb_util:to_lower(L1) => Spec,
        <<"unregistered0000000000000000000000000000000">> => Spec },
    Registered = #{ L1 => #{}, L2 => #{} },
    ?assertEqual(#{ L1 => Spec }, fast_ledgers(Registered, Configured)),
    ?assertEqual(#{ L1 => Spec }, fast_ledgers(Registered, #{ L1 => Spec })).

fast_ledger_credit_plans_test() ->
    Root = <<"root">>, Ledger = <<"ledger">>,
    Deposit = #{ <<"id">> => <<"base:900">>, <<"creditId">> => <<"2">>,
        <<"ledger">> => Ledger, <<"account">> => <<"alice">>,
        <<"quantity">> => <<"10">>, <<"status">> => <<"ready">> },
    ?assertNot(credit_processed(#{ <<"credit">> => #{ <<"floor">> => 1 } }, <<"2">>)),
    [{lane, _, Credit}] = credit_plans(Root, Ledger,
        #{ <<"credit">> => #{ <<"floor">> => 1, <<"above">> => [] } }, [Deposit]),
    ?assertEqual(<<"2">>, maps:get(<<"creditid">>, Credit)),
    ?assertEqual(<<"base:900">>, maps:get(<<"depositid">>, Credit)),
    [{root, _, Ack}] = credit_plans(Root, Ledger,
        #{ <<"credit">> => #{ <<"floor">> => 2, <<"above">> => [] } }, [Deposit]),
    ?assertEqual(<<"Ledger-Credited">>, maps:get(<<"action">>, Ack)),
    % Canonical holder entry uses the same durable root-credit queue as a
    % bridge deposit; the id stays intact for the lane's replay witness.
    Entry = Deposit#{ <<"id">> => <<"entry:alice:1">>,
        <<"kind">> => <<"entry">>, <<"creditId">> => <<"3">> },
    [{lane, _, EntryCredit}] = credit_plans(Root, Ledger,
        #{ <<"credit">> => #{ <<"floor">> => 2, <<"above">> => [] } }, [Entry]),
    ?assertEqual(<<"entry:alice:1">>, maps:get(<<"depositid">>, EntryCredit)),
    ?assertEqual(<<"3">>, maps:get(<<"creditid">>, EntryCredit)),
    ?assertEqual([], credit_plans(Root, Ledger, #{},
        [Deposit#{ <<"status">> => <<"credited">> }])).

fast_ledger_exit_plans_test() ->
    Ledger = <<"ledger">>,
    Exit = #{ <<"id">> => <<"7">>, <<"status">> => <<"pending">>,
        <<"account">> => <<"alice">>, <<"chain">> => <<"base">>,
        <<"token">> => <<"0xt">>, <<"to">> => <<"0xrecipient">>,
        <<"quantity">> => <<"10">> },
    [{root, _, RootVote}] = exit_plans(Ledger, [Exit], []),
    ?assertEqual(<<"Ledger-Exit">>, maps:get(<<"action">>, RootVote)),
    ?assertEqual(<<"7">>, maps:get(<<"exit-id">>, RootVote)),
    ?assertNot(maps:is_key(<<"releasesig">>, RootVote)),
    Receipt = #{ <<"key">> => <<"ledger|7">>, <<"status">> => <<"accepted">>,
        <<"withdrawalId">> => <<"12">> },
    [{lane, _, Accepted}] = exit_plans(Ledger, [Exit], [Receipt]),
    ?assertEqual(<<"12">>, maps:get(<<"withdrawalid">>, Accepted)),
    Rejected = Receipt#{ <<"status">> => <<"rejected">>, <<"error">> => <<"no reserve">> },
    [{lane, _, Rejection}] = exit_plans(Ledger, [Exit], [Rejected]),
    ?assertEqual(<<"no reserve">>, maps:get(<<"error">>, Rejection)),
    ?assertEqual([], exit_plans(Ledger, [Exit#{ <<"status">> => <<"accepted">> }], [])).

fast_ledger_move_plans_test() ->
    Root = <<"root">>, Source = <<"source">>, Destination = <<"destination">>,
    Allowed = #{ Source => #{}, Destination => #{} },
    Move = #{ <<"id">> => <<"7">>, <<"source">> => Source,
        <<"destination">> => Destination, <<"account">> => <<"alice">>,
        <<"quantity">> => <<"10">>, <<"status">> => <<"pending">> },
    [{root, RootKey, RootVote}] = move_root_plans(4, Source, [Move], [], Allowed),
    ?assertEqual(<<"ledger-move-root:source|7">>, RootKey),
    ?assertEqual(<<"Ledger-Move-Root">>, maps:get(<<"action">>, RootVote)),
    ?assertEqual(<<"7">>, maps:get(<<"move-id">>, RootVote)),
    ?assertNot(maps:is_key(<<"attestorepoch">>, RootVote), "the certificate carries the epoch"),
    ?assertEqual([], move_root_plans(4, Source, [Move], [],
        maps:remove(Destination, Allowed))),
    Receipt = #{ <<"key">> => <<"source|7">>, <<"root">> => Root,
        <<"source">> => Source, <<"destination">> => Destination,
        <<"moveId">> => <<"7">>, <<"creditId">> => <<"9">>,
        <<"account">> => <<"alice">>, <<"quantity">> => <<"10">>,
        <<"epoch">> => 4, <<"status">> => <<"accepted">> },
    ?assertEqual([], move_root_plans(4, Source, [Move], [Receipt], Allowed)),
    [{{lane, Destination}, CreditKey, Credit},
     {{lane, Source}, ResultKey, Result}] =
        move_receipt_plans(Root, [Receipt], Allowed),
    ?assertEqual(<<"ledger-move-credit:destination:9">>, CreditKey),
    ?assertEqual(<<"Ledger-Move-Credit">>, maps:get(<<"action">>, Credit)),
    ?assertEqual(<<"4">>, maps:get(<<"attestorepoch">>, Credit)),
    ?assertEqual(<<"ledger-move-result:source:7:accepted">>, ResultKey),
    ?assertEqual(<<"Ledger-Move-Result">>, maps:get(<<"action">>, Result)),
    Rejected = maps:without([<<"creditId">>], Receipt#{
        <<"status">> => <<"rejected">>, <<"error">> => <<"cap">> }),
    [{{lane, Source}, _, Rejection}] = move_receipt_plans(Root, [Rejected], Allowed),
    ?assertEqual(<<"cap">>, maps:get(<<"error">>, Rejection)),
    ?assertEqual([], move_receipt_plans(Root, [Receipt], maps:remove(Source, Allowed))),
    ?assertEqual([], move_receipt_plans(<<"other-root">>, [Receipt], Allowed)).

%% @doc A message to a lane is sent again only once the lane has computed past
%% the slot its last copy was scheduled at, and only while the lane shows its
%% leg unapplied. 2026-12-07: L1 ran 15,000 slots behind its own schedule,
%% still showed settled moves pending, and every pass of three relayers and
%% three nodes re-sent their receipts, each copy another slot on L1.
lane_resend_after_compute_test() ->
    Result = #{ <<"action">> => <<"Ledger-Move-Result">>, <<"moveid">> => <<"2852">> },
    Credit = #{ <<"action">> => <<"Ledger-Move-Credit">>, <<"creditid">> => <<"1841">> },
    Pending = [#{ <<"id">> => <<"2852">>, <<"status">> => <<"pending">> }],
    Seen = fun(Slot) -> #{ slot => Slot, info => #{ <<"moveCredit">> =>
        #{ <<"floor">> => 1840, <<"above">> => [] } }, moves => Pending } end,
    K = <<"ledger-move-result:L1:2852:accepted">>,
    % Never scheduled: due, however far behind the lane is.
    ?assert(lane_due(K, Result, Seen(2887000), #{})),
    ?assert(lane_due(K, Result, Seen(unknown), #{})),
    Sent = #{ K => 2900313 },
    [?assertNot(lane_due(K, Result, Seen(S), Sent), Why) || {S, Why} <- [
        {2887000, "13,000 slots behind its copy"}, {2900312, "one short"},
        {2900313, "computed AT the copy is not past it"},
        {unknown, "an unreadable at-slot proves nothing"}]],
    ?assert(lane_due(K, Result, Seen(2900314), Sent), "past it and still pending"),
    % Past it and visibly applied: never due.
    Done = (Seen(2900314))#{ moves => [] },
    ?assertNot(lane_due(K, Result, Done, Sent), "a readable lane without the row finished it"),
    ?assertNot(lane_due(K, Result,
        Done#{ moves => [#{ <<"id">> => <<"2852">>, <<"status">> => <<"accepted">> }] }, Sent)),
    ?assertNot(lane_due(K, Result, Done, #{}), "nor is a first copy of an applied leg"),
    % An unreadable lane: the same rule on its at-slot and the recorded slot.
    Blind = fun(Slot) -> #{ slot => Slot, info => unknown, moves => unknown } end,
    ?assertNot(lane_due(K, Result, Blind(2900313), Sent)),
    ?assertNot(lane_due(K, Result, Blind(unknown), Sent)),
    ?assert(lane_due(K, Result, Blind(2900314), Sent)),
    % The destination's moveCredit watermark shows a credit applied.
    CK = <<"ledger-move-credit:L2:1841">>,
    ?assert(lane_due(CK, Credit, Seen(10), #{})),
    Covered = fun(Mark) -> (Seen(10))#{ info => #{ <<"moveCredit">> => Mark } } end,
    ?assertNot(lane_due(CK, Credit, Covered(#{ <<"floor">> => 1841 }), #{})),
    ?assertNot(lane_due(CK, Credit, Covered(#{ <<"floor">> => 0, <<"above">> => [1841] }), #{})),
    ?assert(lane_due(CK, Credit, Covered(#{ <<"floor">> => 1841.0 }), #{}),
        "an inexact watermark proves nothing"),
    % A replica-planned lane message carries only its slot: the slot rule alone.
    Replica = #{ <<"action">> => <<"Ledger-Credit">> },
    ?assertNot(lane_due(<<"lane-credit:L1:3">>, Replica, #{ slot => 5 }, #{ <<"lane-credit:L1:3">> => 5 })),
    ?assert(lane_due(<<"lane-credit:L1:3">>, Replica, #{ slot => 6 }, #{ <<"lane-credit:L1:3">> => 5 })).

%% @doc `once_lane/5' records the slot the scheduler assigned and waits on it;
%% a send that never got a slot is due again at once.
once_lane_test() ->
    Tags = #{ <<"action">> => <<"Ledger-Move-Result">>, <<"moveid">> => <<"2852">> },
    K = <<"ledger-move-result:L1:2852:accepted">>,
    Seen = fun(Slot) -> #{ slot => Slot, info => #{},
        moves => [#{ <<"id">> => <<"2852">>, <<"status">> => <<"pending">> }] } end,
    Count = counters:new(1, []),
    Reply = fun(R) -> fun() -> counters:add(Count, 1, 1), R end end,
    St0 = #{},
    St1 = once_lane(K, Tags, Seen(2887000), St0, Reply({ok, #{ <<"slot">> => <<"2900313">> }})),
    ?assertEqual(#{ K => 2900313 }, maps:get(lane_sent, St1)),
    ?assertEqual([K], maps:get(planned, St1)),
    St2 = lists:foldl(fun(S, Acc) ->
        once_lane(K, Tags, Seen(S), Acc, Reply({ok, #{ <<"slot">> => 1 }}))
    end, St1, [2890000, 2900000, 2900313]),
    ?assertEqual(1, counters:get(Count, 1), "held while the lane has not computed past it"),
    ?assertEqual(#{ K => 2900313 }, maps:get(lane_sent, St2)),
    % A failed send raises (the pass's guard records it) and keeps the record.
    ?assertError({send_failed, _},
        once_lane(K, Tags, Seen(2900314), St2, Reply({error, #{ <<"status">> => 502 }}))),
    % A reply naming no slot records none, so the next pass sends again.
    St3 = once_lane(K, Tags, Seen(2900314), St2, Reply({ok, #{}})),
    ?assertEqual(#{}, maps:get(lane_sent, St3)),
    St4 = once_lane(K, Tags, Seen(2900314), St3, Reply({ok, #{ <<"slot">> => 2900400 }})),
    ?assertEqual(#{ K => 2900400 }, maps:get(lane_sent, St4)),
    ?assertEqual(4, counters:get(Count, 1)),
    % An applied leg is neither sent nor this pass's work.
    St5 = once_lane(K, Tags, (Seen(2900401))#{ moves => [] }, #{}, Reply({ok, #{}})),
    ?assertEqual(#{}, St5),
    ?assertEqual(4, counters:get(Count, 1)).

%% A published key arrives as a value or as JSON text, at any depth of text.
published_value_test() ->
    ?assertEqual(2887656, published_value(2887656)),
    ?assertEqual(2887656, published_value(<<"2887656">>)),
    % As a live node answers `accept: application/json' (2026-12-07).
    ?assertEqual(2887656, published_value(<<"{\"ao-result\":\"body\",\"body\":2887656}">>)),
    ?assertEqual([#{ <<"id">> => <<"7">> }], published_value(<<"[{\"id\":\"7\"}]">>)),
    ?assertEqual(#{ <<"floor">> => 2 },
        published_value(hb_json:encode(hb_json:encode(#{ <<"floor">> => 2 })))),
    ?assertException(_, _, published_value(<<"<!doctype html><html></html>">>)).

%% @doc A lane is replicated only for a root decision that needs its
%% evidence: a ready deposit into it, or a pending exit or move it publishes.
%% Finished rows, another lane's deposit, a credited deposit and peer traffic
%% (which never appears in either list) need no replica; an unreadable hint
%% replicates.
lane_needed_test() ->
    L = <<"lane-a">>, Other = <<"lane-b">>,
    Ready = #{<<"ledger">> => L, <<"status">> => <<"ready">>},
    Idle = {ok, [#{<<"id">> => <<"1">>, <<"status">> => <<"accepted">>},
        #{<<"id">> => <<"2">>, <<"status">> => <<"rejected">>}]},
    ?assertNot(lane_needed(L, [], {ok, []}), "no work"),
    ?assertNot(lane_needed(L, [], Idle), "only finished exits and moves"),
    ?assertNot(lane_needed(L, [Ready#{<<"ledger">> => Other}], Idle), "another lane's deposit"),
    ?assertNot(lane_needed(L, [Ready#{<<"status">> => <<"credited">>}], Idle), "a credited deposit"),
    ?assert(lane_needed(L, [Ready], {ok, []}), "enter: a ready deposit"),
    ?assert(lane_needed(L, [], {ok, [#{<<"id">> => <<"3">>, <<"status">> => <<"pending">>}]}),
        "exit or rebalancing move pending"),
    ?assert(lane_needed(L, [], {error, unreadable}), "unreadable hint replicates"),
    ?assertEqual([#{<<"a">> => 1}], lane_rows_value(<<"[{\"a\":1}]">>)),
    ?assertEqual([], lane_rows_value(hb_json:encode(<<"[]">>))),
    ?assertError(_, lane_rows_value(hb_json:decode(<<"{}">>))).

%% @doc The plan for a root sequence is keyed by that sequence alone, so a
%% retry reuses its journal whatever arrived since. Only an advanced verified
%% root sequence creates a new publication journal; move IDs keep a batch that
%% somehow lands twice from settling twice.
root_release_retry_sequence_test() ->
    Root = <<"root">>, Ledger = <<"lane">>, Me = <<"authority">>,
    Registry = #{<<"scheduler">> => Me},
    Move = #{<<"id">> => <<"8">>, <<"root">> => Root, <<"source">> => Ledger,
        <<"destination">> => Root, <<"status">> => <<"pending">>,
        <<"account">> => <<"holder">>, <<"quantity">> => <<"50">>},
    Rows = #{Ledger => #{<<"sequence">> => <<"4">>, <<"epoch">> => 7,
        <<"status">> => <<"executed">>}},
    Plan = root_release_plans(Root, Ledger, Registry, [Move], [], 7, 3, Rows, Me),
    [{root, Key, Tags}] = Plan,
    ?assertEqual(Plan, root_release_plans(Root, Ledger, Registry, [Move], [], 7, 3, Rows, Me)),
    ?assertEqual(<<"5">>, maps:get(<<"rootsequence">>, Tags)),
    ?assertEqual(<<"8:holder:50">>, maps:get(<<"moves">>, Tags)),
    Later = Move#{<<"id">> => <<"9">>},
    [{root, Key, Grown}] = root_release_plans(Root, Ledger, Registry, [Later, Move], [], 7, 3, Rows, Me),
    ?assertEqual(<<"8:holder:50,9:holder:50">>, maps:get(<<"moves">>, Grown)),
    Advanced = Rows#{Ledger := (maps:get(Ledger, Rows))#{<<"sequence">> => <<"5">>}},
    [{root, NewKey, NewTags}] = root_release_plans(Root, Ledger, Registry, [Move], [], 7, 3, Advanced, Me),
    ?assertNotEqual(Key, NewKey),
    ?assertEqual(Tags#{<<"rootsequence">> := <<"6">>}, NewTags),
    ?assertEqual([], root_release_plans(Root, Ledger, Registry, [Move], [], 7, 3, Rows, <<"stranger">>)),
    % A ledger on its node's Ed25519 scheduling key names the node's RSA
    % wallet as its authority: that wallet is who releases, not the key.
    Keyed = #{<<"scheduler">> => <<"ed25519-key">>, <<"authority">> => Me},
    ?assertMatch([{root, _, _}], root_release_plans(Root, Ledger, Keyed, [Move], [], 7, 3, Rows, Me)),
    ?assertEqual([], root_release_plans(Root, Ledger, Keyed, [Move], [], 7, 3, Rows, <<"ed25519-key">>)),
    lists:foreach(fun(Status) ->
        Receipt = #{<<"key">> => <<"lane|8">>, <<"status">> => Status},
        ?assertEqual([], root_release_plans(Root, Ledger, Registry, [Move], [Receipt], 7, 3, Rows, Me))
    end, [<<"accepted">>, <<"rejected">>]).

%% @doc A batch is the longest run of pending exits, lowest id first, whose
%% carrier fits Arweave's 2,048 tag bytes for the current committee.
root_release_batch_fits_carrier_test() ->
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    Root = Id(), Ledger = Id(), Me = Id(),
    Moves = [#{<<"id">> => integer_to_binary(N), <<"root">> => Root, <<"source">> => Ledger,
        <<"destination">> => Root, <<"status">> => <<"pending">>,
        <<"account">> => Id(), <<"quantity">> => <<"123456789">>} || N <- lists:seq(1001, 1040)],
    Rows = #{Ledger => #{<<"sequence">> => <<"99999">>}},
    Batch = fun(Committee) ->
        [{root, _, Tags}] = root_release_plans(Root, Ledger, #{<<"scheduler">> => Me},
            lists:reverse(Moves), [], 2, Committee, Rows, Me),
        Entries = binary:split(maps:get(<<"moves">>, Tags), <<",">>, [global]),
        Operation = #{<<"action">> => <<"Ledger-Release">>, <<"ledger">> => Ledger,
            <<"moves">> => maps:get(<<"moves">>, Tags), <<"attestor-epoch">> => <<"2">>,
            <<"root-sequence">> => <<"100000">>},
        Carrier = 1234 + 66 * (Committee div 2 + 1) + byte_size(hb_json:encode(Operation)),
        ?assert(Carrier =< 2048),
        ?assert(Carrier + 1 + byte_size(hd(Entries)) > 2048),
        ?assertEqual(<<"1001">>, hd(binary:split(hd(Entries), <<":">>))),
        length(Entries)
    end,
    ?assertEqual(9, Batch(3)),
    ?assertEqual(4, Batch(11)).

relay_failure_isolation_test() ->
    St = #{ skipped => #{} },
    St2 = guard(<<"ledger:item">>, St, fun() -> error(broken_item) end),
    ?assert(maps:is_key(<<"ledger:item">>, maps:get(skipped, St2))).

admin_vote_tags_test() ->
    Root = <<"qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo">>,
    Bridge = <<"0x1111111111111111111111111111111111111111">>,
    SuiBridge = <<"0x034401905bebdf8c04f3cd5f04f442a39372c8dc321c29edfb4f9cb30b23ab96">>,
    Solana = dev_bridge_attestor_sign:base58_encode(binary:copy(<<1>>, 32)),
    SolanaToken = dev_bridge_attestor_sign:base58_encode(binary:copy(<<2>>, 32)),
    Cfg = #{ <<"pusd">> => Root,
        <<"base">> => #{ <<"chain-id">> => 8453, <<"contract">> => Bridge },
        <<"solana">> => #{ <<"program">> => Solana },
        <<"sui">> => #{ <<"bridge">> => SuiBridge } },
    Keys = #{ base => binary:copy(<<1>>, 32),
        solana => binary:copy(<<2>>, 32), sui => binary:copy(<<3>>, 32) },
    Proposal = #{ <<"id">> => 8, <<"kind">> => <<"admin">>,
        <<"op">> => <<"add-token">>, <<"priorEpoch">> => 4,
        <<"currentEpoch">> => 4, <<"newEpoch">> => 4, <<"epoch">> => 4,
        <<"admin">> => #{ <<"chain">> => <<"solana">>,
            <<"token">> => SolanaToken, <<"nonces">> => #{ <<"solana">> => 7 } } },
    Add = admin_vote_tags(Proposal, Cfg, Keys),
    ?assertEqual(<<"4">>, maps:get(<<"currentepoch">>, Add)),
    ?assertEqual(<<"4">>, maps:get(<<"newepoch">>, Add)),
    ?assert(maps:is_key(<<"solanasig">>, Add)),
    ?assertNot(maps:is_key(<<"basesig">>, Add)),
    ?assertNot(maps:is_key(<<"suisig">>, Add)),
    % The vote signs exactly the message at the root's frozen nonce.
    Msg = dev_bridge_attestor_sign:solana_admin(Solana, Root, 4, 7, 1, SolanaToken, true),
    ?assertEqual(signature_hex(dev_bridge_attestor_sign:ed25519_sign(Msg, maps:get(solana, Keys))),
        maps:get(<<"solanasig">>, Add)),
    % No nonce, or not a whole number: nothing is signed, and
    % proposal_signatures serves no signature for it.
    NoNonce = Proposal#{ <<"admin">> => #{ <<"chain">> => <<"solana">>, <<"token">> => SolanaToken } },
    ?assertError({bad_admin_nonce, <<"solana">>, none}, admin_vote_tags(NoNonce, Cfg, Keys)),
    ?assertEqual(#{}, proposal_signatures(NoNonce, Cfg, Keys)),
    ?assertError({bad_admin_nonce, <<"solana">>, <<"7">>}, admin_vote_tags(Proposal#{ <<"admin">> =>
        #{ <<"chain">> => <<"solana">>, <<"token">> => SolanaToken,
            <<"nonces">> => #{ <<"solana">> => <<"7">> } } }, Cfg, Keys)),
    % A nonce for another chain does not stand in for the token's own.
    ?assertError({bad_admin_nonce, <<"solana">>, none}, admin_vote_tags(Proposal#{ <<"admin">> =>
        #{ <<"chain">> => <<"solana">>, <<"token">> => SolanaToken,
            <<"nonces">> => #{ <<"base">> => 7 } } }, Cfg, Keys)),
    Unpause = admin_vote_tags(Proposal#{ <<"op">> => <<"unpause">>,
        <<"admin">> => #{ <<"nonces">> => #{ <<"base">> => 1, <<"solana">> => 2, <<"sui">> => 3 } } }, Cfg, Keys),
    ?assert(maps:is_key(<<"basesig">>, Unpause)),
    ?assert(maps:is_key(<<"solanasig">>, Unpause)),
    ?assert(maps:is_key(<<"suisig">>, Unpause)),
    BaseOnly = admin_vote_tags(Proposal#{ <<"op">> => <<"unpause">>,
        <<"admin">> => #{ <<"nonces">> => #{ <<"base">> => 1 } } }, Cfg, Keys),
    ?assert(maps:is_key(<<"basesig">>, BaseOnly)),
    ?assertNot(maps:is_key(<<"solanasig">>, BaseOnly)),
    ?assertNot(maps:is_key(<<"suisig">>, BaseOnly)),
    ?assertError({bad_admin_epochs, 4, 4, 5, 4},
        admin_epoch(Proposal#{ <<"newEpoch">> => 5 })).

l1_unsigned_test() ->
    Process = hb_util:human_id(crypto:strong_rand_bytes(32)),
    TX = l1_unsigned(Process, #{ <<"action">> => <<"Bridge-Sign">>,
        <<"withdrawalid">> => <<"7">> }),
    ?assertEqual(2, TX#tx.format),
    ?assertEqual(0, TX#tx.data_size),
    ?assertEqual(<<>>, TX#tx.data),
    ?assertEqual(<<>>, TX#tx.target),
    ?assertEqual({<<"Assign-To">>, Process},
        lists:keyfind(<<"Assign-To">>, 1, TX#tx.tags)),
    ?assert(lists:member({<<"action">>, <<"Bridge-Sign">>}, TX#tx.tags)).

local_withdrawal_test() ->
    St = #{ namespace => 300 },
    ?assertEqual(<<"7">>, local_withdrawal((300 bsl 32) bor 7, St)),
    ?assertEqual(false, local_withdrawal((299 bsl 32) bor 7, St)).

%% The signature a node posts for a Base withdrawal is the one the contract
%% recovers: the same vector dev_bridge_attestor_sign checks against viem.
withdrawal_signature_base_test() ->
    W = #{ <<"id">> => <<"7">>, <<"chain">> => <<"base">>,
        <<"token">> => <<"0x2222222222222222222222222222222222222222">>,
        <<"to">> => <<"0x3333333333333333333333333333333333333333">>, <<"amount">> => <<"1234567">> },
    Cfg = #{ <<"pusd">> => <<"qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo">>,
        <<"base">> => #{ <<"chain-id">> => 8453,
        <<"contract">> => <<"0x1111111111111111111111111111111111111111">> } },
    ?assertEqual(
        <<"0x7763e686307224e8f0791bd0b59c7ae7bcb4efdb77d903891d2032fc8cb5f129",
          "253a9cc81621497731181da8760a91e117de44990e15dfc8681ce92222ded9861b">>,
        withdrawal_signature(W, 3, Cfg, #{ base => binary:copy(<<1>>, 32) }, 5)).

%%% The AO side on v0.11 ------------------------------------------------------

%% A stand-in PUSD on `lua-patch@1.0': it publishes `bridgeinfo' naming the
%% node as its only attestor, with one open administration vote its operator
%% approved, and records each `Attestor-Vote' as `<proposal>:<committer>;'.
-define(TEST_TOKEN, "0x2222222222222222222222222222222222222222").
-define(TEST_TO, <<"0x3333333333333333333333333333333333333333">>).

fake_pusd(Me, Opts) -> fake_pusd(Me, Opts, <<"lua-patch@1.0">>).

%% A `lua@5.3a' PUSD is a counter of what it was sent, enough to compute.
fake_pusd(Me, Opts, Device = <<"lua@5.3a">>) ->
    spawn_pusd(Me, Opts, Device, <<
        "function compute(base, req)\n"
        "  local body = req.body or req\n"
        "  base.count = (base.count or 0) + 1\n"
        "  base.last = tostring(body.action or '')\n"
        "  return base\n"
        "end\n"
    >>);
fake_pusd(Me, Opts, Device) ->
    Info = hb_json:encode(#{
        <<"epoch">> => 2, <<"namespace">> => 0,
        <<"attestors">> => [#{ <<"ao">> => Me }],
        <<"proposals">> => [#{ <<"id">> => 1, <<"status">> => <<"open">>,
            <<"op">> => <<"pause">>, <<"kind">> => <<"admin">>,
            <<"priorEpoch">> => 2, <<"currentEpoch">> => 2,
            <<"newEpoch">> => 2, <<"epoch">> => 2,
            <<"approvals">> => #{ Me => true },
            <<"votes">> => #{} }]
    }),
    Script = <<
        "Votes = Votes or ''\n"
        "Signs = Signs or ''\n"
        "W = W or {}\n"
        "local function wjson()\n"
        "  local out = {}\n"
        "  for _, w in ipairs(W) do\n"
        "    local sigs = {}\n"
        "    for k, v in pairs(w.sigs) do sigs[#sigs + 1] = '\"' .. k .. '\":\"' .. v .. '\"' end\n"
        "    out[#out + 1] = '{\"id\":\"' .. w.id .. '\",\"chain\":\"base\",\"status\":\"pending\",'\n"
        "      .. '\"token\":\"", ?TEST_TOKEN, "\",\"to\":\"' .. w.to\n"
        "      .. '\",\"amount\":\"' .. w.amount .. '\",\"sigs\":{' .. table.concat(sigs, ',') .. '}}'\n"
        "  end\n"
        "  return '[' .. table.concat(out, ',') .. ']'\n"
        "end\n"
        "function compute(req)\n"
        "  local body = req.body or req\n"
        "  local action = tostring(body.action or '')\n"
        "  local who = ''\n"
        "  for _, c in pairs(body.commitments or {}) do who = tostring(c.committer) end\n"
        "  if action == 'Attestor-Vote' then\n"
        "    Votes = Votes .. tostring(body.proposalid) .. ':' .. who .. ';'\n"
        "  elseif action == 'Redeem' then\n"
        "    W[#W + 1] = { id = tostring(#W + 1), to = tostring(body.to),\n"
        "      amount = tostring(body.amount), sigs = {} }\n"
        "  elseif action == 'Bridge-Sign' then\n"
        "    Signs = Signs .. tostring(body.withdrawalid) .. '=' .. tostring(body.releasesig) .. ';'\n"
        "    for _, w in ipairs(W) do\n"
        "      if w.id == tostring(body.withdrawalid) then w.sigs[who] = tostring(body.releasesig) end\n"
        "    end\n"
        "  end\n"
        "  return { patches = {\n"
        "    { path = '/bridgeinfo', value = [==[", Info/binary, "]==] },\n"
        "    { path = '/withdrawals', value = wjson() },\n"
        "    { path = '/signs', value = Signs },\n"
        "    { path = '/votes', value = Votes } }, results = {} }\n"
        "end\n"
    >>,
    spawn_pusd(Me, Opts, Device, Script).

spawn_pusd(Me, Opts, Device, Script) ->
    Process = hb_message:commit(#{
        <<"device">> => <<"process@1.0">>,
        <<"type">> => <<"Process">>,
        <<"scheduler-device">> => <<"scheduler@1.0">>,
        <<"execution-device">> => Device,
        <<"module">> => #{ <<"content-type">> => <<"application/lua">>, <<"body">> => Script },
        <<"authority">> => [Me],
        <<"scheduler-location">> => Me
    }, Opts),
    {ok, _} = hb_cache:write(Process, Opts),
    hb_util:human_id(hb_message:id(Process, all, Opts)).

ao_test_opts() ->
    #{
        <<"store">> => hb_test_utils:test_store(hb_store_lmdb),
        <<"priv-wallet">> => ar_wallet:new(),
        <<"port">> => 10000 + rand:uniform(20000),
        <<"hosts-block-internal">> => false
    }.

ao_test_cfg(Pusd, Dir) ->
    _ = file:make_dir(Dir),
    #{ <<"pusd">> => Pusd, <<"keys-file">> => <<Dir/binary, "/keys.json">>,
        <<"state-file">> => <<Dir/binary, "/state.json">>,
        <<"follow-file">> => <<Dir/binary, "/follow.json">> }.

%% One pass against a PUSD: it reads `bridgeinfo', finds itself in the set,
%% and plans ONE Attestor-Apply certificate for the proposal its operator
%% approved. It sends no per-member vote.
vote_reaches_pusd(Cfg0, Opts) ->
    St0 = initial_state(Cfg0, Opts),
    % A first message, so PUSD has computed and published something.
    {ok, _} = send(#{ <<"action">> => <<"Ping">> }, St0),
    {ok, View, _} = view(maps:get(<<"pusd">>, Cfg0), St0),
    ?assertMatch(#{ <<"epoch">> := 2 }, key(<<"bridgeinfo">>, View)),
    St1 = pass(St0),
    ?assertMatch(#{ member := true, last_error := null }, St1),
    ?assertMatch([{<<"apply:1">>, #{<<"action">> := <<"Attestor-Apply">>, <<"proposal-id">> := <<"1">>}}],
        [P || {<<"apply:", _/binary>>, _} = P <- maps:get(committee, St1)]),
    ?assertEqual(<<>>, raw(<<"votes">>, St1)).

%% A plain-string key of the real PUSD, read where it runs.
raw(Key, #{ cfg := Cfg, opts := Opts }) ->
    {ok, Proc} = hb_cache:read(maps:get(<<"pusd">>, Cfg), Opts),
    case hb_ao:resolve(Proc, <<"now/", Key/binary>>, Opts) of
        {ok, V} -> V;
        _ -> <<>>
    end.

%% Signed messages posted to PUSD's scheduler, PUSD read from this node's own
%% replica of it.
pusd_vote_test_() ->
    {timeout, 60, fun() ->
        hb:init(),
        Opts = ao_test_opts(),
        Node = hb_http_server:start_node(Opts),
        Me = hb_util:human_id(ar_wallet:to_address(hb_opts:get(<<"priv-wallet">>, none, Opts))),
        Pusd = fake_pusd(Me, Opts),
        Dir = <<"/tmp/bridge-ao-vote">>,
        _ = os:cmd("rm -rf " ++ binary_to_list(Dir)),
        Cfg = (ao_test_cfg(Pusd, Dir))#{ <<"scheduler-url">> => url(Node),
            <<"replica-dir">> => <<Dir/binary, "/replica">> },
        vote_reaches_pusd(Cfg, Opts)
    end}.

%% The node's `start' hook runs the loop, and its endpoints answer under the
%% new name.
start_hook_test_() ->
    {timeout, 60, fun() ->
        hb:init(),
        Opts = ao_test_opts(),
        Dir = <<"/tmp/bridge-ao-start">>,
        Node = hb_http_server:start_node(Opts#{
            <<"on">> => #{ <<"start">> => #{ <<"device">> => <<"bridge-attestor@1.0">> } },
            <<"bridge">> => (ao_test_cfg(<<"no-such-pusd">>, Dir))#{
                <<"scheduler-url">> => <<"http://127.0.0.1:1">> }
        }),
        try
            % The loop serves its keys once it has made them: `start' only
            % spawns it, so the first GET can beat it.
            {ok, Res} = until_ok(fun() ->
                hb_http:get(Node, <<"/~bridge-attestor@1.0/keys">>, Opts) end, 50),
            Keys = hb_json:decode(hb_maps:get(<<"body">>, Res, Res, Opts)),
            Me = hb_util:human_id(ar_wallet:to_address(hb_opts:get(<<"priv-wallet">>, none, Opts))),
            ?assertMatch(#{ <<"ao">> := Me, <<"base">> := <<"0x", _:40/binary>>,
                <<"sui">> := <<"0x", _:64/binary>> }, Keys),
            {ok, _} = hb_http:get(Node, <<"/~bridge-attestor@1.0/status">>, Opts)
        after
            stop_loop()
        end
    end}.

until_ok(Fun, 0) -> Fun();
until_ok(Fun, N) ->
    case Fun() of
        {ok, _} = Ok -> Ok;
        _ -> timer:sleep(200), until_ok(Fun, N - 1)
    end.

stop_loop() ->
    case hb_name:lookup(?NAME) of
        Pid when is_pid(Pid) -> hb_name:unregister(?NAME), stop_and_wait(Pid);
        _ -> ok
    end.

%%% Hardening -----------------------------------------------------------------

%% `start' is reachable over HTTP, so it takes its configuration from the
%% node's own options, never from the request: a request cannot start a loop
%% or make a keys file at a path it chose.
start_ignores_request_config_test() ->
    stop_loop(),
    Dir = <<"/tmp/bridge-start-req">>,
    _ = file:make_dir(Dir),
    File = <<Dir/binary, "/keys.json">>,
    _ = file:delete(File),
    Body = #{ <<"bridge">> => #{ <<"pusd">> => <<"p">>, <<"keys-file">> => File } },
    {ok, #{ <<"body">> := Body }} =
        start(#{}, #{ <<"body">> => Body }, #{ <<"only">> => local }),
    timer:sleep(500),
    Running = hb_name:lookup(?NAME),
    stop_loop(),
    ?assertNot(is_pid(Running)),
    ?assertEqual({error, enoent}, file:read_file_info(File)).

%% One chain raising (here Base, with no `rpc') fails that chain alone: the
%% others still scan, and its cursor stays where it was.
scan_isolates_a_crashing_chain_test() ->
    Cursors = #{ <<"base">> => 7 },
    ?assertEqual({[], Cursors}, scan(#{ <<"base">> => #{} }, Cursors, #{})),
    ?assertEqual({[], Cursors},
        scan(#{ <<"base">> => #{ <<"rpc">> => 1 } }, Cursors, #{})).

%% A failed pass shows and logs no URL (RPC URLs carry API keys) and no
%% call arguments, only class, reason and where.
failure_hides_urls_and_args_test() ->
    Url = <<"https://base-mainnet.g.alchemy.com/v2/SECRET">>,
    T = [{maps, get, [<<"pusd">>, #{ <<"rpc">> => Url }], []},
        {?MODULE, pass, 1, [{file, "dev_bridge_attestor.erl"}, {line, 211}]}],
    {Shown, Logged} = failure(error, {badmatch, {error, {post_json, Url, x}}}, T),
    Text = iolist_to_binary([Shown, io_lib:format("~p", [Logged])]),
    ?assertEqual(nomatch, binary:match(Text, <<"SECRET">>)),
    ?assertNotEqual(nomatch, binary:match(Text, <<"base-mainnet.g.alchemy.com">>)),
    ?assertNotEqual(nomatch, binary:match(Text, <<"211">>)).

%% A withdrawal PUSD publishes that cannot be signed (a bad `to', a chain this
%% node does not run) is skipped and reported; the rest still sign.
malformed_withdrawal_is_skipped_test() ->
    W = fun(Id, Chain, To) -> #{ <<"id">> => Id, <<"chain">> => Chain,
        <<"status">> => <<"pending">>, <<"amount">> => <<"1">>, <<"to">> => To,
        <<"token">> => <<"0x2222222222222222222222222222222222222222">> } end,
    St = #{ me => <<"me">>, namespace => 0, sent => #{}, skipped => #{},
        keys => #{ base => binary:copy(<<1>>, 32) },
        cfg => #{ <<"pusd">> => <<"qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo">>, <<"base">> => #{ <<"chain-id">> => 8453,
            <<"contract">> => <<"0x1111111111111111111111111111111111111111">> } } },
    Good = W(<<"11">>, <<"base">>, <<"0x3333333333333333333333333333333333333333">>),
    St1 = chain_signatures(#{}, [W(<<"9">>, <<"base">>, <<"0xnot-an-address">>),
        W(<<"10">>, <<"eth">>, <<"0x3333333333333333333333333333333333333333">>), not_a_map, Good], 0, St),
    % Only the withdrawal this node can sign is served; the rest are skipped.
    ?assertEqual([<<"11">>], maps:keys(maps:get(withdrawal, maps:get(chain_sigs, St1)))),
    ?assertMatch({ok, #{<<"signer">> := <<"me">>, <<"withdrawal">> := <<"11">>, <<"sig">> := <<"0x", _/binary>>}},
        chain_sig_answer(withdrawal, <<"11">>, St1)),
    % Nothing is signed for a request: an id the pass did not sign is unknown,
    % whatever the requester claims about it.
    ?assertEqual({error, not_found}, chain_sig_answer(withdrawal, <<"9">>, St1)),
    ?assertEqual({error, not_found}, chain_sig_answer(withdrawal, <<"12">>, St1)),
    ?assertEqual({error, not_found}, chain_sig_answer(proposal, <<"11">>, St1)),
    ?assertEqual({error, not_found}, chain_sig_answer(withdrawal, <<"11">>, St)),
    % The endpoint answers from the pass's published row, with no loop
    % running: a request can neither queue behind a pass nor make one sign.
    undefined = hb_name:lookup(?NAME),
    Parent = self(),
    Owner = spawn(fun() -> publish_chain_sigs(St1), Parent ! served, receive stop -> ok end end),
    receive served -> ok after 2000 -> error(not_served) end,
    try
        ?assertMatch({ok, _}, chain_sig(#{}, #{ <<"withdrawal">> => <<"11">> }, #{})),
        ?assertMatch({error, #{ <<"status">> := 404 }}, chain_sig(#{}, #{ <<"withdrawal">> => <<"9">> }, #{})),
        ?assertMatch({error, #{ <<"status">> := 400 }},
            chain_sig(#{}, #{ <<"withdrawal">> => <<"11">>, <<"proposal">> => <<"1">> }, #{}))
    after stop_and_wait(Owner)
    end.

%% A key file holds the BLS secret beside the chain secrets, owner-only, and
%% no endpoint answer carries a secret. A key file from before the BLS key
%% gains one, once; a partial BLS entry is refused rather than replaced.
bls_key_file_test() ->
    Dir = <<"/tmp/bls-keys-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>>,
    ok = file:make_dir(Dir),
    File = <<Dir/binary, "/keys.json">>,
    K = load_keys(File),
    {Secret, Public} = maps:get(bls, K),
    ?assertEqual(K, load_keys(File)),
    {ok, Info} = file:read_file_info(File),
    ?assertEqual(8#600, element(8, Info) band 8#777),
    Me = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Public0x = public_keys(#{ me => Me, keys => K }),
    ?assertEqual(<<"0x", (dev_bridge_attestor_sign:hex(Public))/binary>>, maps:get(<<"bls">>, Public0x)),
    Answer = hb_json:encode(Public0x),
    ?assertEqual(nomatch, binary:match(Answer, dev_bridge_attestor_sign:hex(Secret))),
    ?assertEqual(nomatch, binary:match(Answer, dev_bridge_attestor_sign:hex(maps:get(base, K)))),
    % The registration proof verifies at the root's possession check.
    ?assertMatch({ok, _}, hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
        #{<<"path">> => <<"possession">>, <<"ao">> => Me, <<"bls">> => maps:get(<<"bls">>, Public0x),
            <<"pop">> => maps:get(<<"blsPop">>, Public0x)}, #{})),
    Old = <<Dir/binary, "/old.json">>,
    ok = file:write_file(Old, hb_json:encode(#{<<"base">> => dev_bridge_attestor_sign:hex(maps:get(base, K)),
        <<"solana">> => dev_bridge_attestor_sign:hex(maps:get(solana, K)),
        <<"sui">> => dev_bridge_attestor_sign:hex(maps:get(sui, K))})),
    Upgraded = load_keys(Old),
    ?assertEqual(maps:get(base, K), maps:get(base, Upgraded)),
    ?assertEqual(Upgraded, load_keys(Old)),
    Partial = <<Dir/binary, "/partial.json">>,
    ok = file:write_file(Partial, hb_json:encode(#{<<"base">> => <<"01">>, <<"solana">> => <<"01">>,
        <<"sui">> => <<"01">>, <<"bls">> => dev_bridge_attestor_sign:hex(Secret)})),
    ?assertError(bls_key_file_is_partial, load_keys(Partial)).

%%% The replica: what is signed comes from this node's own PUSD ------------------

%% A wallet's message, scheduled on PUSD where it runs.
schedule_as(Wallet, Tags, Pusd, Opts) ->
    Signed = hb_message:commit(Tags#{ <<"target">> => Pusd },
        Opts#{ <<"priv-wallet">> => Wallet }, <<"httpsig@1.0">>),
    {ok, _} = hb_cache:write(Signed, Opts),
    {ok, Proc} = hb_cache:read(Pusd, Opts),
    {ok, _} = hb_ao:resolve({as, <<"process@1.0">>, Proc},
        #{ <<"path">> => <<"schedule">>, <<"method">> => <<"POST">>, <<"body">> => Signed }, Opts).

%% A scheduler node running PUSD, whose HTTP replies pass through `Hostile'
%% first (identity for an honest node), and an attestor that reads it as its
%% `scheduler-url'. PUSD holds one pending Base withdrawal: 5 to TEST_TO.
replica_setup(Name, MakeHostile) ->
    replica_setup(Name, MakeHostile, <<"lua-patch@1.0">>).
replica_setup(Name, MakeHostile, Device) ->
    hb:init(),
    Opts = ao_test_opts(),
    Hostile = MakeHostile(hb_opts:get(<<"priv-wallet">>, none, Opts)),
    Me = hb_util:human_id(ar_wallet:to_address(hb_opts:get(<<"priv-wallet">>, none, Opts))),
    Pusd = fake_pusd(Me, Opts, Device),
    Hook = fun(_, HookReq = #{ <<"request">> := Req, <<"body">> := Body }, _) ->
        Path = hb_util:bin(hb_maps:get(<<"path">>, Req, <<>>, #{})),
        {ok, HookReq#{ <<"body">> => Hostile(Path, Body) }}
    end,
    Node = hb_http_server:start_node(Opts#{
        <<"on">> => #{ <<"response">> => #{ <<"device">> => #{ <<"response">> => Hook } } } }),
    Dir = <<"/tmp/bridge-replica-", Name/binary>>,
    _ = os:cmd("rm -rf " ++ binary_to_list(Dir)),
    Cfg = (ao_test_cfg(Pusd, Dir))#{
        <<"scheduler-url">> => url(Node),
        <<"replica-dir">> => <<Dir/binary, "/replica">>,
        <<"base">> => #{ <<"rpc">> => <<"http://127.0.0.1:1">>, <<"chain-id">> => 8453,
            <<"contract">> => <<"0x1111111111111111111111111111111111111111">> } },
    St = initial_state(Cfg, Opts),
    {ok, _} = send(#{ <<"action">> => <<"Ping">> }, St),
    schedule_as(ar_wallet:new(), #{ <<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
        <<"amount">> => <<"5">> }, Pusd, Opts),
    St.

url(Node) -> hb_util:bin(string:trim(hb_util:list(Node), trailing, "/")).

honest(_Wallet) -> fun(_Path, Body) -> Body end.

%% The release signatures this node serves from chain-sig, as `<id>=<sig>;'.
signs(St) ->
    Map = maps:get(withdrawal, maps:get(chain_sigs, St, #{}), #{}),
    iolist_to_binary([[Id, "=", Sig, ";"] || {Id, Sig} <- lists:sort(maps:to_list(Map))]).

%% The signature this node owes PUSD's real withdrawal 1.
true_signature(St = #{ cfg := Cfg, keys := Keys }) ->
    withdrawal_signature(#{ <<"id">> => <<"1">>, <<"chain">> => <<"base">>,
        <<"token">> => <<?TEST_TOKEN>>, <<"to">> => ?TEST_TO, <<"amount">> => <<"5">> },
        2, Cfg, Keys, maps:get(namespace, St)).

%% @doc The frozen processes a genesis is built from are computed by this node
%% from their scheduler's verified assignments, wherever they are scheduled
%% (bench, 2026-12-13: the old root and lanes were all on paralith, and rng
%% and public, resolving them in-process, crashed with function_clause and
%% never voted). Here the old process is on another node and this one's store
%% has never held it: it is computed at its final slot; asked for any other
%% slot, or from a node it cannot reach, the plan says why and nothing is read.
frozen_state_of_a_process_on_another_node_test_() ->
    {timeout, 120, fun() ->
        #{ cfg := Cfg, opts := NodeOpts } = replica_setup(<<"frozen-remote">>, fun honest/1),
        Pusd = maps:get(<<"pusd">>, Cfg),
        Url = maps:get(<<"scheduler-url">>, Cfg),
        Mine = NodeOpts#{ <<"store">> => [hb_test_utils:test_store()] },
        ?assertMatch({error, _}, hb_cache:read(Pusd, Mine#{ <<"store">> => [hb_test_utils:test_store()] })),
        Args = fun(D) -> #{ opts => Mine, dir => <<"/tmp/bridge-replica-frozen-remote/", D/binary>>,
            deadline => infinity } end,
        {ok, _, _, #{ slot := Head }} = lib_bridge_replica:view(Pusd, Url, Args(<<"probe">>)),
        State = frozen_state(Pusd, Head, Url, Args(<<"a">>)),
        ?assert(is_map(State)),
        ?assert(maps:size(State) > 0),
        ?assertThrow({genesis, <<_/binary>>}, frozen_state(Pusd, Head - 1, Url, Args(<<"a">>))),
        ?assertThrow({genesis, <<_/binary>>}, frozen_state(Pusd, Head, <<"http://127.0.0.1:1">>, Args(<<"b">>))),
        % Through the plan: not computable is the pass's error, never a crash.
        Plan = #{ <<"root">> => #{ <<"pid">> => Pusd, <<"slot">> => Head - 1 }, <<"lanes">> => [],
            <<"funder">> => Pusd },
        St = #{ cfg => Cfg#{ <<"genesis-plan">> => Plan,
            <<"replica-dir">> => <<"/tmp/bridge-replica-frozen-remote/c">> }, opts => Mine },
        ?assertMatch(#{ genesis_error := <<"bridge.genesis-plan: ", _/binary>> },
            element(2, plan_geneses(Plan, St)))
    end}.

replica_signs_its_own_withdrawal_test_() ->
    {timeout, 120, fun() ->
        St = replica_setup(<<"honest">>, fun honest/1),
        St1 = pass(St),
        ?assertMatch(#{ member := true, last_error := null }, St1),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% A replica far behind is brought forward a slice at a time, and no slice
%% after the first starts once its deadline has passed; the pass that cut it
%% short acts on what it has, and the next picks up there. Before, one call
%% replayed the whole schedule however long that took: after the efbce1663
%% restart (2026-11-16) every node's attestor spent an hour replaying a fast
%% ledger from slot 0 inside one pass, and passed nothing meanwhile.
replica_catches_up_in_slices_test_() ->
    {timeout, 120, fun() ->
        St = #{ cfg := Cfg, opts := Opts } = replica_setup(<<"slices">>, fun honest/1),
        Pusd = maps:get(<<"pusd">>, Cfg),
        Url = maps:get(<<"scheduler-url">>, Cfg),
        Passed = erlang:monotonic_time(millisecond) - 1,
        Args = #{ opts => Opts, dir => maps:get(<<"replica-dir">>, Cfg),
            slice => 1, deadline => Passed },
        Info = fun(A) -> {ok, _, _, I} = lib_bridge_replica:view(Pusd, Url, A), I end,
        ?assertMatch(#{ slot := 0, stopped := <<"catching up", _/binary>> }, Info(Args)),
        ?assertMatch(#{ slot := 1, stopped := <<"catching up", _/binary>> }, Info(Args)),
        #{ slot := Head, stopped := null } = Info(Args#{ deadline => infinity }),
        % Caught up, a deadline that has passed cuts nothing short.
        ?assertEqual(#{ slot => Head, head => Head, stopped => null }, Info(Args)),
        St1 = pass(St),
        ?assertMatch(#{ member := true, last_error := null }, St1),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% The node running PUSD publishes a withdrawal list of its own making:
%% withdrawal 1 redirected and enlarged, and a 7 that PUSD never made. The
%% attestor signs only what its own replica holds: the real 1.
hostile_withdrawal_list_is_not_signed_test_() ->
    {timeout, 120, fun() ->
        Fake = hb_json:encode([
            #{ <<"id">> => <<"1">>, <<"chain">> => <<"base">>, <<"status">> => <<"pending">>,
                <<"token">> => <<?TEST_TOKEN>>, <<"amount">> => <<"999">>, <<"sigs">> => #{},
                <<"to">> => <<"0x4444444444444444444444444444444444444444">> },
            #{ <<"id">> => <<"7">>, <<"chain">> => <<"base">>, <<"status">> => <<"pending">>,
                <<"token">> => <<?TEST_TOKEN>>, <<"amount">> => <<"999">>, <<"sigs">> => #{},
                <<"to">> => <<"0x4444444444444444444444444444444444444444">> }]),
        Lie = fun(Path, Body) ->
            case binary:match(Path, <<"withdrawals">>) of
                nomatch -> Body;
                _ -> Fake
            end
        end,
        St = replica_setup(<<"list">>, fun(_) -> Lie end),
        St1 = pass(St),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% Rewrite the Redeem's assignment in every schedule the node serves.
tamper_redeem(Fun) ->
    fun(Path, Body) ->
        case binary:match(Path, <<"schedule">>) of
            nomatch -> Body;
            _ ->
                Opts = #{ <<"hashpath">> => ignore },
                Loaded = hb_cache:ensure_all_loaded(Body, Opts),
                As = hb_maps:get(<<"assignments">>, Loaded, #{}, Opts),
                Loaded#{ <<"assignments">> => maps:map(
                    fun(_, A) when is_map(A) ->
                            case hb_maps:get(<<"action">>, hb_maps:get(<<"body">>, A, #{}, Opts), none, Opts) of
                                <<"Redeem">> -> Fun(A);
                                _ -> A
                            end;
                       (_, A) -> A
                    end, As) }
        end
    end.

%% A schedule whose assignment no longer carries the scheduler's signature:
%% the replica halts there and nothing is signed, not even the real 1.
bad_scheduler_signature_halts_replica_test_() ->
    {timeout, 120, fun() ->
        St = replica_setup(<<"badsig">>,
            fun(_) -> tamper_redeem(fun(A) -> A#{ <<"timestamp">> => 1 } end) end),
        St1 = pass(St),
        ?assertEqual(<<>>, signs(St1)),
        ?assertMatch(#{ stopped := <<"assignment not signed by the scheduler", _/binary>> },
            maps:get(replica, St1))
    end}.

%% A compromised scheduler re-signs an assignment whose message it altered:
%% the message's own signature fails, and nothing is signed.
forged_message_halts_replica_test_() ->
    {timeout, 120, fun() ->
        Forge = fun(Wallet) -> fun(A) ->
            Body = hb_maps:get(<<"body">>, A, #{}, #{}),
            Unsigned = maps:without([<<"commitments">>], A),
            hb_message:commit(Unsigned#{ <<"body">> => Body#{ <<"amount">> => <<"999">> } },
                #{ <<"priv-wallet">> => Wallet })
        end end,
        St = replica_setup(<<"forged">>, fun(W) -> tamper_redeem(Forge(W)) end),
        St1 = pass(St),
        ?assertEqual(<<>>, signs(St1)),
        ?assertMatch(#{ stopped := <<"message signature does not verify", _/binary>> },
            maps:get(replica, St1))
    end}.


%%% Only what was verified is used --------------------------------------------

%% Rewrite every served schedule: each assignment through `Fun(Slot, A)'
%% (a list of assignments to serve in its place), then all of them re-signed
%% by `Wallet' in slot order, the chain carried over the new signatures.
reschedule(Wallet, Fun) ->
    fun(Path, Body) ->
        case binary:match(Path, <<"schedule">>) of
            nomatch -> Body;
            _ ->
                Opts = #{ <<"hashpath">> => ignore },
                Loaded = hb_cache:ensure_all_loaded(Body, Opts),
                As = hb_maps:get(<<"assignments">>, Loaded, #{}, Opts),
                Sorted = [A || {N, A} <- lists:keysort(1,
                    [{catch hb_util:int(K), V} || {K, V} <- maps:to_list(As), is_map(V)]), is_integer(N)],
                case Sorted of [] -> Body; _ ->
                Served = lists:append([Fun(A) || A <- Sorted]),
                First = hb_util:int(hb_maps:get(<<"slot">>, hd(Sorted), 0, Opts)),
                Chain0 = hb_maps:get(<<"base-hashpath">>, hd(Sorted), <<>>, Opts),
                {Signed, _} = lists:foldl(
                    fun(A, {Acc, {N, Chain}}) ->
                        S = hb_message:commit(
                            (maps:without([<<"commitments">>], A))#{
                                <<"slot">> => N, <<"base-hashpath">> => Chain },
                            #{ <<"priv-wallet">> => Wallet }),
                        Next = hb_path:hashpath(Chain, hb_message:id(S, all, #{}),
                            hb_path:hashpath_alg(#{}, #{}), #{}),
                        {Acc#{ integer_to_binary(N) => S }, {N + 1, Next}}
                    end, {#{}, {First, Chain0}}, Served),
                Loaded#{ <<"assignments">> => Signed }
                end
        end
    end.

redeem(A) ->
    hb_maps:get(<<"action">>, hb_maps:get(<<"body">>, A, #{}, #{}), none, #{}) =:= <<"Redeem">>.

%% A server without PUSD's scheduler key names itself PUSD's scheduler in the
%% process it serves, and serves a schedule it signed, the Redeem in it twice.
%% The process's own signature does not cover that: nothing is accepted, and
%% the withdrawal it invented (2) is not signed.
forged_process_is_not_used_test_() ->
    {timeout, 120, fun() ->
        Hostile = ar_wallet:new(),
        HostileAddr = hb_util:human_id(ar_wallet:to_address(Hostile)),
        Twice = reschedule(Hostile, fun(A) ->
            case redeem(A) of true -> [A, A]; false -> [A] end end),
        St = replica_setup(<<"forged-process">>, fun(_) ->
            fun(Path, Body) ->
                case is_map(Body) andalso hb_maps:get(<<"type">>, Body, none, #{}) of
                    <<"Process">> -> Body#{ <<"scheduler-location">> => HostileAddr };
                    _ -> Twice(Path, Body)
                end
            end
        end),
        St1 = pass(St),
        ?assertEqual(nomatch, binary:match(signs(St1), <<"2=">>)),
        ?assertEqual(<<>>, signs(St1))
    end}.

%% A server adds a commitment of its own to an assignment. Only PUSD's
%% scheduler's signature is used, so the chain carries on past it.
added_commitment_is_not_used_test_() ->
    {timeout, 120, fun() ->
        Stranger = ar_wallet:new(),
        Add = fun(Path, Body) ->
            case binary:match(Path, <<"schedule">>) of
                nomatch -> Body;
                _ ->
                    Opts = #{ <<"hashpath">> => ignore },
                    Loaded = hb_cache:ensure_all_loaded(Body, Opts),
                    As = hb_maps:get(<<"assignments">>, Loaded, #{}, Opts),
                    Loaded#{ <<"assignments">> => maps:map(
                        fun(<<"0">>, A) -> hb_message:commit(A, #{ <<"priv-wallet">> => Stranger });
                           (_, A) -> A
                        end, As) }
            end
        end,
        St = replica_setup(<<"added-commitment">>, fun(_) -> Add end),
        St1 = pass(St),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% State another computation on this node left in the shared hot cache under
%% PUSD's ID is not the replica's: it computes PUSD itself.
hot_cache_is_not_read_test_() ->
    {timeout, 120, fun() ->
        St = #{ cfg := Cfg, me := Me } = replica_setup(<<"hot-cache">>, fun honest/1),
        Pusd = maps:get(<<"pusd">>, Cfg),
        Table = lib_process_cache_hot,
        case ets:whereis(Table) of
            undefined ->
                Self = self(),
                spawn(fun() -> ets:new(Table, [named_table, public, ordered_set]),
                    Self ! table, receive after infinity -> ok end end),
                receive table -> ok end;
            _ -> ok
        end,
        Fake = #{
            <<"bridgeinfo">> => hb_json:encode(#{ <<"attestors">> => [#{ <<"ao">> => Me }],
                <<"namespace">> => 0, <<"epoch">> => 2 }),
            <<"withdrawals">> => hb_json:encode([#{ <<"id">> => <<"9">>, <<"chain">> => <<"base">>,
                <<"status">> => <<"pending">>, <<"token">> => <<?TEST_TOKEN>>, <<"amount">> => <<"999">>,
                <<"sigs">> => #{}, <<"to">> => <<"0x4444444444444444444444444444444444444444">> }])
        },
        [ets:insert(Table, {{Pusd, Slot}, Fake}) || Slot <- [0, 1]],
        St1 = try pass(St) after [ets:delete(Table, {Pusd, Slot}) || Slot <- [0, 1]] end,
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% Replace the Redeem's message with `Make()' and re-sign the assignment as
%% PUSD's (compromised) scheduler, keeping its slot and chain.
replace_redeem(Wallet, Make) ->
    tamper_redeem(fun(A) ->
        Orig = hb_maps:get(<<"body">>, A, #{}, #{}),
        hb_message:commit((maps:without([<<"commitments">>], A))#{ <<"body">> => Make(Orig) },
            #{ <<"priv-wallet">> => Wallet })
    end).

%% A genuinely signed Redeem addressed to another process, scheduled on PUSD:
%% it is not PUSD's message, and nothing is signed.
message_for_another_process_is_not_used_test_() ->
    {timeout, 120, fun() ->
        Other = hb_util:human_id(crypto:strong_rand_bytes(32)),
        Make = fun(_Orig) ->
            hb_message:commit(#{ <<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
                <<"amount">> => <<"5">>, <<"target">> => Other },
                #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>)
        end,
        St = replica_setup(<<"other-target">>, fun(W) -> replace_redeem(W, Make) end),
        St1 = pass(St),
        ?assertEqual(<<>>, signs(St1)),
        ?assertMatch(#{ stopped := <<"message is for another process", _/binary>> },
            maps:get(replica, St1))
    end}.

%% A signed message without a `target', scheduled on PUSD: the honest
%% scheduler takes the process from the path, so any wallet can send one. The
%% assignment says the slot is PUSD's; the replica goes on past it, and the
%% Redeem it carries is signed. Only a provenance failure stops a replica.
message_without_target_is_pusds_test_() ->
    {timeout, 120, fun() ->
        Make = fun(_Orig) ->
            hb_message:commit(#{ <<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
                <<"amount">> => <<"5">> },
                #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>)
        end,
        St = replica_setup(<<"no-target">>, fun(W) -> replace_redeem(W, Make) end),
        St1 = pass(St),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% A signed Assign-To authorizes the root even without a native TX target.
message_with_assign_to_is_pusds_test_() ->
    {timeout, 120, fun() ->
        Make = fun(Orig) ->
            hb_message:commit(#{<<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
                <<"amount">> => <<"5">>,
                <<"assign-to">> => hb_maps:get(<<"target">>, Orig, #{})},
                #{<<"priv-wallet">> => ar_wallet:new()}, <<"httpsig@1.0">>)
        end,
        St = replica_setup(<<"assign-to">>, fun(W) -> replace_redeem(W, Make) end),
        St1 = pass(St),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% An hmac names whoever it claims to: a message whose only commitment is an
%% hmac carrying a committer is unsigned, and nothing is signed.
hmac_is_not_a_signature_test_() ->
    {timeout, 120, fun() ->
        Claimed = hb_committer:uri(hb_util:human_id(ar_wallet:to_address(ar_wallet:new()))),
        Make = fun(Orig) ->
            Pusd = hb_maps:get(<<"target">>, Orig, none, #{}),
            M = hb_message:commit(#{ <<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
                <<"amount">> => <<"5">>, <<"target">> => Pusd }, #{}, #{ <<"type">> => <<"unsigned">> }),
            M#{ <<"commitments">> => maps:map(fun(_, C) -> C#{ <<"committer">> => Claimed } end,
                maps:get(<<"commitments">>, M)) }
        end,
        St = replica_setup(<<"hmac">>, fun(W) -> replace_redeem(W, Make) end),
        St1 = pass(St),
        ?assertEqual(<<>>, signs(St1))
    end}.

%% A cursor that cannot be read means starting over from what verifies, not a
%% crash.
unreadable_cursor_starts_over_test_() ->
    {timeout, 120, fun() ->
        St = #{ cfg := Cfg } = replica_setup(<<"cursor">>, fun honest/1),
        _ = pass(St),
        Cursor = <<(maps:get(<<"replica-dir">>, Cfg))/binary, "/", (maps:get(<<"pusd">>, Cfg))/binary,
            ".cursor.json">>,
        ok = file:write_file(Cursor, <<"not json">>),
        St2 = pass(St),
        ?assertMatch(#{ member := true, last_error := null }, St2)
    end}.

%% A replica's computed store holds every slot's state, the work of the build
%% that computed it. The prod root's replicas computed its two Attestor-Approve
%% slots on a build that refused them, and kept that result across the
%% upgrade that fixed it: no node ever saw the approvals, so none authored the
%% Attestor-Apply. A cursor written under another compute key (code that
%% computes PUSD otherwise, `lib_bridge_replica:compute_key/1') drops the
%% computed store, and only it: the assignments it verified are kept, so the
%% replica recomputes from them and fetches nothing again (an upgrade used to
%% replay every root slot from the network, for hours). A cursor from before
%% the two stores drops both and replays; this code's own keeps everything.
replica_of_another_build_recomputes_test_() ->
    {timeout, 120, fun() ->
        St = #{ cfg := Cfg, opts := Opts } = replica_setup(<<"build">>, fun honest/1),
        ?assertMatch(#{ member := true, last_error := null }, pass(St)),
        Pusd = maps:get(<<"pusd">>, Cfg),
        Dir = maps:get(<<"replica-dir">>, Cfg),
        Base = <<Dir/binary, "/", Pusd/binary>>,
        Cursor = <<Base/binary, ".cursor.json">>,
        Store = fun(Name) -> #{ <<"store">> => [#{ <<"store-module">> => hb_store_lmdb,
            <<"name">> => Name }] } end,
        Verified = Store(Base),
        Computed = Store(<<Base/binary, ".computed">>),
        {ok, Bin} = file:read_file(Cursor),
        Written = #{ <<"compute">> := _, <<"slot">> := Head, <<"computed">> := Head } =
            hb_json:decode(Bin),
        Cached = fun(S) ->
            {ok, Id} = hb_cache:write(#{ <<"computed">> => hb_util:encode(crypto:strong_rand_bytes(8)) }, S),
            Id
        end,
        Kept = Cached(Computed),
        ?assertMatch(#{ member := true, last_error := null }, pass(St)),
        ?assertMatch({ok, _}, hb_cache:read(Kept, Computed)),
        % Another compute key: the computed store goes, the verified slots stay,
        % and the replica stands at its slot with nothing computed yet.
        Stale = Cached(Computed),
        Assignment = Cached(Verified),
        ok = file:write_file(Cursor, hb_json:encode(Written#{ <<"compute">> => <<"another">> })),
        R = lib_bridge_replica:load(Pusd, maps:get(<<"scheduler-url">>, Cfg), Opts, Dir),
        ?assertMatch(#{ slot := Head, computed := -1 }, R),
        ?assertEqual({error, not_found}, hb_cache:read(Stale, Computed)),
        ?assertMatch({ok, _}, hb_cache:read(Assignment, Verified)),
        ?assertMatch(#{ member := true, last_error := null, replica := #{ stopped := null } },
            pass(St)),
        {ok, Rewritten} = file:read_file(Cursor),
        ?assertEqual(Written, hb_json:decode(Rewritten)),
        % A cursor from before the two stores: both go, and it replays.
        ok = file:write_file(Cursor, hb_json:encode(maps:remove(<<"layout">>, Written))),
        ?assertMatch(#{ member := true, last_error := null }, pass(St)),
        ?assertEqual({error, not_found}, hb_cache:read(Assignment, Verified)),
        {ok, Replayed} = file:read_file(Cursor),
        ?assertEqual(Written, hb_json:decode(Replayed))
    end}.

%% A ~200-slot root, the size of prod's on 2026-11-16, caught up from nothing
%% and recomputed after a compute change, each in seconds: no slice replays
%% the slots before it (`process-snapshot-target'), and the recompute reads
%% the assignments it kept.
replica_catches_up_in_seconds_test_() ->
    {timeout, 300, fun() ->
        #{ cfg := Cfg, opts := Opts } = replica_setup(<<"speed">>, fun honest/1),
        Pusd = maps:get(<<"pusd">>, Cfg),
        Url = maps:get(<<"scheduler-url">>, Cfg),
        Dir = maps:get(<<"replica-dir">>, Cfg),
        Wallet = ar_wallet:new(),
        lists:foreach(fun(N) ->
            schedule_as(Wallet, #{ <<"action">> => <<"Ping">>,
                <<"n">> => integer_to_binary(N) }, Pusd, Opts)
        end, lists:seq(1, 200)),
        Args = #{ opts => Opts, dir => Dir },
        Timed = fun() ->
            T0 = erlang:monotonic_time(millisecond),
            {ok, _, _, Info} = lib_bridge_replica:view(Pusd, Url, Args),
            {erlang:monotonic_time(millisecond) - T0, Info}
        end,
        {Fresh, #{ slot := Head, head := Head, stopped := null }} = Timed(),
        ?assert(Head >= 200),
        Cursor = <<Dir/binary, "/", Pusd/binary, ".cursor.json">>,
        {ok, Bin} = file:read_file(Cursor),
        ok = file:write_file(Cursor,
            hb_json:encode((hb_json:decode(Bin))#{ <<"compute">> => <<"another">> })),
        {Recomputed, #{ slot := Head, stopped := null }} = Timed(),
        ?debugFmt("~p slots: caught up in ~p ms, recomputed in ~p ms",
            [Head, Fresh, Recomputed]),
        ?assert(Fresh < 30000),
        ?assert(Recomputed < 15000)
    end}.

%% The compute key covers what computes PUSD (`lib_bridge_replica'): every
%% module of HyperBEAM or the Lua VM that runs while a replica recomputes a
%% PUSD of each Lua device, from nothing and from its snapshot, is listed in
%% `?COMPUTE_MODULES' or set aside, for a reason, in `?OFF_COMPUTE_MODULES'.
%% A module put on that path and not listed would let an upgrade that changes
%% it keep states the old code computed.
compute_path_is_listed_test_() ->
    {timeout, 300, fun() ->
        lists:foreach(fun compute_path_is_listed/1, [<<"lua-patch@1.0">>, <<"lua@5.3a">>])
    end}.

compute_path_is_listed(Device) ->
    #{ cfg := Cfg, opts := Opts } =
        replica_setup(<<"path-", (hb_util:bin(erlang:unique_integer([positive])))/binary>>,
            fun honest/1, Device),
    Pusd = maps:get(<<"pusd">>, Cfg),
    Url = maps:get(<<"scheduler-url">>, Cfg),
    Dir = maps:get(<<"replica-dir">>, Cfg),
    schedule_as(ar_wallet:new(), #{ <<"action">> => <<"Ping">> }, Pusd, Opts),
    % Verified, and computed once, so every module the computation needs is
    % loaded; then the computed store dropped, as a compute change does.
    {ok, _, _, #{ slot := Head, stopped := null }} =
        lib_bridge_replica:view(Pusd, Url, #{ opts => Opts, dir => Dir }),
    ?assert(Head >= 2),
    Cursor = <<Dir/binary, "/", Pusd/binary, ".cursor.json">>,
    Drop = fun() ->
        {ok, Bin} = file:read_file(Cursor),
        ok = file:write_file(Cursor,
            hb_json:encode((hb_json:decode(Bin))#{ <<"compute">> => <<"another">> })),
        #{ computed := -1, slot := Head } = lib_bridge_replica:load(Pusd, Url, Opts, Dir)
    end,
    % From nothing to slot 1, then from that snapshot to the head, then the
    % head as it is read back.
    Run = lib_bridge_replica:compute_path(Drop, [1, Head, Head]),
    Listed = [ M || {_, M} <- lib_bridge_replica:compute_modules(Opts)
        ++ lib_bridge_replica:off_compute_modules(Opts) ],
    ?assert(lists:member(hb_ao, Run)),
    ?assertEqual({Device, []}, {Device, Run -- Listed}).

%% This member publishes nothing from a root view that is not at the root's
%% head (it endorses from one: `endorses_from_snapshot_test_').
behind_the_head_publishes_nothing_test() ->
    Behind = #{ slot => 7, head => 207, stopped => <<"catching up to the canonical ",
        "Arweave schedule: slot 7 of 207">> },
    St = #{ cfg => #{}, sent => #{}, replica => Behind },
    St1 = start_root_publication(<<"root-cert:2:mint:base:2">>, #{}, St),
    ?assertNot(maps:is_key(root_publication, St1)),
    ?assertEqual([<<"root-cert:2:mint:base:2">>], maps:get(planned, St1)).

%% A member endorses from the last root view it verified, behind the root's
%% head or not, and while its loop is busy: the request is checked in its own
%% process against the loop's snapshot, never queued behind a pass. A member
%% that refused while catching up, or whose long pass timed every request
%% out, stopped every L1 move after each roll and whenever a replica lagged
%% (L1 needs RNG and Paralith or public). The root rechecks everything.
endorses_from_snapshot_test_() ->
    {timeout, 120, fun endorses_from_snapshot/0}.
endorses_from_snapshot() ->
    stop_loop(),
    [AuthorWallet, MemberWallet] = [ar_wallet:new() || _ <- [1, 2]],
    Address = fun(W) -> hb_util:human_id(ar_wallet:to_address(W)) end,
    [Author, Me] = [Address(AuthorWallet), Address(MemberWallet)],
    Root = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{ <<"priv-wallet">> => MemberWallet, <<"store">> => hb_test_utils:test_store(),
        <<"bridge">> => #{ <<"pusd">> => Root } },
    {_, PublicKey} = BlsKey = blst_nif:keygen(<<43:256>>),
    Info = #{ <<"epoch">> => 7, <<"ledgers">> => #{}, <<"attestors">> => [#{ <<"ao">> => Me,
        <<"bls">> => <<"0x", (binary:encode_hex(PublicKey, lowercase))/binary>> }] },
    View = {#{ <<"bridgeinfo">> => hb_json:encode(Info),
        <<"balances">> => hb_json:encode(#{ Author => <<"100">> }), <<"rootintents">> => <<"{}">> },
        Opts},
    Signed = hb_message:commit(#{ <<"certificate-version">> => <<"pusd-root/v1">>,
        <<"target">> => Root, <<"author">> => Author, <<"attestor-epoch">> => <<"7">>,
        <<"action">> => <<"Transfer">>, <<"root-sequence">> => <<"1">>,
        <<"recipient">> => Me, <<"quantity">> => <<"50">> },
        #{ <<"priv-wallet">> => AuthorWallet }, <<"ans104@1.0">>),
    % Its last verified view is 200 slots behind the root's head.
    St = #{ cfg => #{ <<"pusd">> => Root }, opts => Opts, me => Me, keys => #{ bls => BlsKey },
        committee => [], root_view => View,
        replica => #{ slot => 7, head => 207, stopped => <<"catching up">> } },
    Parent = self(),
    % The loop published that snapshot and is now in a long pass.
    Busy = spawn(fun() ->
        serve(1, {endorse, maps:with([root_view, committee, cfg, keys, me, opts], St)}),
        Parent ! served,
        receive stop -> ok end
    end),
    receive served -> ok after 5000 -> error(not_served) end,
    hb_name:register(?NAME, Busy),
    try
        T0 = erlang:monotonic_time(millisecond),
        {ok, #{ <<"body">> := JSON }} = root_endorse(#{}, #{ <<"certificate">> => Signed }, Opts),
        ?assert(erlang:monotonic_time(millisecond) - T0 < 10000),
        ?assertMatch(#{ <<"signature">> := _, <<"intent-id">> := _ }, hb_json:decode(JSON)),
        % Still every check: more than the author holds is refused.
        Over = hb_message:commit((hb_message:uncommitted(Signed))#{ <<"quantity">> => <<"101">> },
            #{ <<"priv-wallet">> => AuthorWallet }, <<"ans104@1.0">>),
        ?assertMatch({error, <<"Root operation is not eligible for endorsement: ", _/binary>>},
            root_endorse(#{}, #{ <<"certificate">> => Over }, Opts))
    after
        stop_and_wait(Busy),
        hb_name:unregister(?NAME)
    end.

%% A trusted peer pair's reconciliation is endorsed only on both lanes'
%% `lanepeers' as this member's verified replicas computed them: the totals at
%% the mark they both show. More applied than was sent, a figure the lanes do
%% not show, or a view whose mark is behind the intent's is refused.
peer_settle_endorsement_test() ->
    [AuthorWallet] = [ar_wallet:new()],
    Me = hb_util:human_id(ar_wallet:to_address(AuthorWallet)),
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    [Root, A, B] = [Id(), Id(), Id()],
    Opts = #{ <<"priv-wallet">> => AuthorWallet, <<"store">> => hb_test_utils:test_store() },
    {_, PublicKey} = BlsKey = blst_nif:keygen(<<44:256>>),
    Info = #{ <<"epoch">> => 7, <<"attestors">> => [#{ <<"ao">> => Me,
            <<"bls">> => <<"0x", (binary:encode_hex(PublicKey, lowercase))/binary>> }],
        <<"ledgers">> => #{ A => #{ <<"status">> => <<"active">>, <<"accepts">> => [B] },
            B => #{ <<"status">> => <<"active">>, <<"accepts">> => [A] } } },
    View = {#{ <<"bridgeinfo">> => hb_json:encode(Info), <<"rootintents">> => <<"{}">> }, Opts},
    Lanes = fun(OutMark, Delivered, InMark, Applied) -> #{
        A => #{ <<"peers">> => #{ B => #{ <<"status">> => <<"active">> } },
            <<"out">> => #{ B => #{ <<"seq">> => 9, <<"sent">> => <<"900">>, <<"mark">> => OutMark,
                <<"delivered">> => Delivered, <<"pending">> => 2 } },
            <<"in">> => #{} },
        B => #{ <<"peers">> => #{ A => #{ <<"status">> => <<"active">> } },
            <<"out">> => #{},
            <<"in">> => #{ A => #{ <<"mark">> => InMark, <<"applied">> => Applied,
                <<"above">> => 0, <<"total">> => Applied } } } } end,
    St = fun(LanePeers) -> #{ cfg => #{ <<"pusd">> => Root }, opts => Opts, me => Me,
        keys => #{ bls => BlsKey }, committee => [], lane_peers => LanePeers } end,
    Settle = fun(Seq, Quantity, Applied) -> hb_message:commit(#{
        <<"certificate-version">> => <<"pusd-root/v1">>, <<"target">> => Root,
        <<"author">> => Me, <<"attestor-epoch">> => <<"7">>,
        <<"action">> => <<"Ledger-Peer-Settle">>, <<"source">> => A, <<"destination">> => B,
        <<"peer-seq">> => Seq, <<"quantity">> => Quantity, <<"applied">> => Applied },
        #{ <<"priv-wallet">> => AuthorWallet }, <<"ans104@1.0">>) end,
    Approve = fun(Intent, LanePeers) -> root_certificate_approval(Intent, View, St(LanePeers)) end,
    Even = Lanes(4, <<"400">>, 4, <<"400">>),
    ?assertMatch({ok, #{ <<"signer">> := Me }}, Approve(Settle(<<"4">>, <<"400">>, <<"400">>), Even)),
    Refused = {error, <<"Root operation is not eligible for endorsement: committee evidence">>},
    % B claims more applied than A sent: refused, whatever the intent says.
    Over = Lanes(4, <<"400">>, 4, <<"450">>),
    ?assertEqual(Refused, Approve(Settle(<<"4">>, <<"400">>, <<"450">>), Over)),
    ?assertEqual(Refused, Approve(Settle(<<"4">>, <<"400">>, <<"400">>), Over)),
    % Figures the lanes do not show.
    ?assertEqual(Refused, Approve(Settle(<<"4">>, <<"500">>, <<"500">>), Even)),
    ?assertEqual(Refused, Approve(Settle(<<"5">>, <<"400">>, <<"400">>), Even)),
    % This member's view of B is behind the intent's mark.
    Stale = Lanes(4, <<"400">>, 3, <<"300">>),
    ?assertEqual(Refused, Approve(Settle(<<"4">>, <<"400">>, <<"400">>), Stale)),
    % No verified view of a lane at all.
    ?assertEqual(Refused, Approve(Settle(<<"4">>, <<"400">>, <<"400">>), maps:remove(B, Even))).

%% Each record has one author among the members, the same on every member.
one_author_per_record_test() ->
    Info = #{ <<"attestors">> => [#{}, #{}, #{}] },
    lists:foreach(fun(N) ->
        Key = <<"root-cert:2:mint:base:", (integer_to_binary(N))/binary>>,
        Authors = [I || I <- [0, 1, 2],
            author(Key, #{ index => I, root_certificate_info => Info })],
        ?assertEqual(1, length(Authors))
    end, lists:seq(1, 50)).

%% The bound on a root-endorse request is twice the largest real one: an
%% ANS-104 intent whose operation fills what bridge-root accepts (2,048
%% bytes). Below the bound with no RSA-PSS signature, or above it signed,
%% the request is refused before it can queue on the loop.
root_endorse_bound_test() ->
    hb:init(),
    Opts = #{ <<"store">> => hb_test_utils:test_store() },
    Wallet = ar_wallet:new(),
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    Root = Id(),
    Base = #{ <<"certificate-version">> => <<"pusd-root/v1">>, <<"target">> => Root,
        <<"author">> => hb_util:human_id(ar_wallet:to_address(Wallet)),
        <<"attestor-epoch">> => <<"7">>, <<"action">> => <<"Ledger-Release">>,
        <<"ledger">> => Id(), <<"root-sequence">> => <<"1">> },
    Operation = maps:without([<<"target">>, <<"author">>, <<"certificate-version">>], Base),
    Fill = 2048 - byte_size(hb_json:encode(Operation#{ <<"moves">> => <<>> })),
    Largest = Base#{ <<"moves">> => binary:copy(<<"9">>, Fill) },
    2048 = byte_size(hb_json:encode(maps:without(
        [<<"target">>, <<"author">>, <<"certificate-version">>], Largest))),
    Signed = hb_message:commit(Largest, #{ <<"priv-wallet">> => Wallet }, <<"ans104@1.0">>),
    % As it arrives over HTTP: the ANS-104 item decoded by its codec.
    Item = hb_message:convert(Signed, <<"ans104@1.0">>, Opts),
    Received = hb_message:convert(Item, <<"structured@1.0">>, <<"ans104@1.0">>, Opts),
    ?assert(erlang:external_size(Signed) < 8192),
    ?assert(erlang:external_size(Received) < 8192),
    ?assert(endorsable(Signed, Opts)),
    ?assert(endorsable(Received, Opts)),
    Padded = hb_message:commit(Largest#{ <<"pad">> => binary:copy(<<"p">>, ?ENDORSE_MAX_BYTES) },
        #{ <<"priv-wallet">> => Wallet }, <<"ans104@1.0">>),
    ?assertNot(endorsable(Padded, Opts)),
    ?assertNot(endorsable(Largest, Opts)),
    ?assertNot(endorsable(Largest#{ <<"commitments">> => #{ <<"x">> =>
        #{ <<"type">> => <<"hmac-sha256">>, <<"commitment-device">> => <<"httpsig@1.0">> } } }, Opts)),
    ?assertNot(endorsable(Largest#{ <<"commitments">> => not_a_map }, Opts)),
    % Refused at the endpoint with no loop running: it never reached one.
    stop_loop(),
    Refused = {error, <<"A signed root operation is required">>},
    ?assertEqual(Refused, root_endorse(#{}, #{ <<"certificate">> => Padded }, Opts)),
    ?assertEqual(Refused, root_endorse(#{}, #{ <<"certificate">> => Largest }, Opts)),
    ?assertEqual({error, <<"The bridge loop is not running on this node">>},
        root_endorse(#{}, #{ <<"certificate">> => Signed }, Opts)).

served_rows_test_() ->
    {timeout, 60, fun served_rows/0}.

%% `keys', `status' and `root-endorse' are answered with the loop suspended:
%% they never queue on it. The keys' possession proof is made once, at start.
served_rows() ->
    hb:init(),
    stop_loop(),
    Dir = <<"/tmp/bridge-served-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>>,
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => hb_test_utils:test_store() },
    Cfg = (ao_test_cfg(<<"no-such-pusd">>, Dir))#{ <<"scheduler-url">> => <<"http://127.0.0.1:1">>,
        <<"interval">> => 600000 },
    St = initial_state(Cfg, Opts),
    ?assertEqual(public_keys(St), maps:get(public, St)),
    Loop = spawn(fun() -> init(Cfg, Opts) end),
    hb_name:register(?NAME, Loop),
    try
        hb_util:wait_until(fun() ->
            case served(status) of
                {ok, #{ <<"body">> := B }} -> maps:get(<<"last-pass">>, hb_json:decode(B)) =/= 0
                    orelse maps:get(<<"last-error">>, hb_json:decode(B)) =/= null;
                _ -> false
            end
        end, 10000),
        erlang:suspend_process(Loop),
        {ok, #{ <<"body">> := KeysJSON }} = keys(#{}, #{}, #{}),
        ?assertEqual(hb_json:decode(hb_json:encode(maps:get(public, St))), hb_json:decode(KeysJSON)),
        ?assertMatch({ok, #{ <<"body">> := _ }}, status(#{}, #{}, #{})),
        Cert = hb_message:commit(#{ <<"target">> => <<"no-such-pusd">> },
            #{ <<"priv-wallet">> => ar_wallet:new() }, <<"ans104@1.0">>),
        ?assertEqual({error, <<"Verified root state is not available">>},
            root_endorse(#{}, #{ <<"certificate">> => Cert }, Opts)),
        erlang:resume_process(Loop)
    after
        stop_and_wait(Loop),
        hb_name:unregister(?NAME)
    end,
    ?assertMatch({error, _}, status(#{}, #{}, #{})).

%%% Several roots -------------------------------------------------------------

%% One root configured the old way is that config, as it always was; `roots'
%% makes one config per root over the shared rest, each with its own files,
%% lanes and chains. A root that would share a file or a `pusd' is not run.
roots_config_test() ->
    [P1, P2, L1, L2] = [hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, 4)],
    Base = #{ <<"contract">> => <<"0x11">>, <<"chain-id">> => 8453 },
    Single = #{ <<"pusd">> => P1, <<"scheduler-url">> => <<"http://s">>,
        <<"state-file">> => <<"/k/bridge-state.json">>, <<"base">> => Base,
        <<"sui">> => #{ <<"bridge">> => <<"0x22">> } },
    ?assertEqual([{1, Single}], roots(Single)),
    ?assertEqual([{1, maps:remove(<<"sui">>, Single#{ <<"chains">> => [<<"base">>] })}],
        roots(Single#{ <<"chains">> => [<<"base">>] })),
    Shared = maps:without([<<"pusd">>], Single#{ <<"replica-dir">> => <<"/c/bridge-replica">>,
        <<"fast-ledgers">> => #{ L1 => #{} } }),
    Pusd = #{ <<"pusd">> => P1, <<"state-file">> => <<"/k/bridge-state.json">>,
        <<"fast-ledgers">> => #{ L1 => #{ <<"node">> => <<"http://l1">> } } },
    Par = #{ <<"pusd">> => P2, <<"chains">> => [<<"arweave">>],
        <<"fast-ledgers">> => #{ L2 => #{ <<"node">> => <<"http://l2">> } } },
    [{1, C1}, {2, C2}] = roots(Shared#{ <<"roots">> => [Pusd, Par] }),
    % PUSD keeps the state file it names, its chains and its own lanes.
    ?assertEqual(<<"/k/bridge-state.json">>, maps:get(<<"state-file">>, C1)),
    ?assertEqual(<<"/c/bridge-replica-", P1/binary>>, maps:get(<<"replica-dir">>, C1)),
    ?assertEqual(<<"bridge-follow-", P1/binary, ".json">>, maps:get(<<"follow-file">>, C1)),
    ?assertEqual(Base, maps:get(<<"base">>, C1)),
    ?assertEqual([L1], maps:keys(maps:get(<<"fast-ledgers">>, C1))),
    % PAR: the shared transport, its own files and lanes, and no scanned chain.
    ?assertEqual(<<"http://s">>, maps:get(<<"scheduler-url">>, C2)),
    ?assertEqual(<<"/k/bridge-state-", P2/binary, ".json">>, maps:get(<<"state-file">>, C2)),
    ?assertEqual(<<"/c/bridge-replica-", P2/binary>>, maps:get(<<"replica-dir">>, C2)),
    ?assertEqual([L2], maps:keys(maps:get(<<"fast-ledgers">>, C2))),
    ?assertEqual([], [C || C <- ?SCANNED_CHAINS, maps:is_key(C, C2)]),
    % A list some loaders hand over as a map keyed 1..N is the same list.
    ?assertEqual([{1, C1}, {2, C2}],
        roots(Shared#{ <<"roots">> => #{ <<"1">> => Pusd, <<"2">> => Par } })),
    % Sharing a file, repeating a root, or naming none: that root is not run,
    % the others are, in their own slots.
    ?assertEqual([1], [S || {S, _} <- roots(Shared#{ <<"roots">> =>
        [Pusd, Par#{ <<"state-file">> => <<"/k/bridge-state.json">> }] })]),
    ?assertEqual([1], [S || {S, _} <- roots(Shared#{ <<"roots">> => [Pusd, Pusd] })]),
    ?assertEqual([2], [S || {S, _} <- roots(Shared#{ <<"roots">> =>
        [maps:remove(<<"pusd">>, Pusd), Par] })]).

%% A root on Arweave alone: nothing is scanned, no withdrawal is signed or
%% certified released, no deposit is minted, and no change gets a chain
%% signature. Its membership still runs: an approved proposal is still
%% applied. PUSD beside it never signs an Arweave withdrawal either.
arweave_only_root_test() ->
    [P1, P2] = [hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, 2)],
    Me = <<"me">>,
    Shared = #{ <<"scheduler-url">> => <<"http://s">>,
        <<"base">> => #{ <<"chain-id">> => 8453,
            <<"contract">> => <<"0x1111111111111111111111111111111111111111">> } },
    [{1, Pusd}, {2, Par}] = roots(Shared#{ <<"roots">> => [#{ <<"pusd">> => P1 },
        #{ <<"pusd">> => P2, <<"chains">> => [<<"arweave">>] }] }),
    ?assertEqual({[], #{}}, scan(Par, #{}, #{})),
    W = fun(Id, Chain) -> #{ <<"id">> => Id, <<"chain">> => Chain, <<"status">> => <<"pending">>,
        <<"amount">> => <<"1">>, <<"to">> => <<"0x3333333333333333333333333333333333333333">>,
        <<"token">> => <<"0x2222222222222222222222222222222222222222">> } end,
    Withdrawals = [W(<<"1">>, <<"base">>), W(<<"2">>, <<"arweave">>)],
    Applied = #{ <<"id">> => 4, <<"status">> => <<"applied">>, <<"priorEpoch">> => 1,
        <<"currentEpoch">> => 1, <<"newEpoch">> => 2, <<"prior">> => [#{ <<"ao">> => Me }],
        <<"set">> => [#{ <<"ao">> => Me, <<"base">> => <<"0x3333333333333333333333333333333333333333">>,
            <<"solana">> => <<"x">>, <<"sui">> => <<"0x">> }] },
    Open = #{ <<"id">> => 5, <<"status">> => <<"open">>, <<"approvals">> => #{ Me => true } },
    Info = #{ <<"proposals">> => [Applied, Open] },
    St = fun(Cfg) -> #{ me => Me, cfg => Cfg, namespace => 0, sent => #{}, skipped => #{},
        committee => [], keys => #{ base => binary:copy(<<1>>, 32) },
        releases => #{ <<"1">> => #{ kind => released, tx => <<"0xb">> },
            <<"2">> => #{ kind => released, tx => <<"ar">> } },
        deposits => #{ <<"arweave:7">> => #{ kind => deposit, chain => <<"arweave">>, nonce => 7,
            token => <<"t">>, recipient => <<"r">>, amount => <<"1">> } } } end,
    Run = fun(Cfg) ->
        S = acknowledge(Withdrawals, chain_signatures(Info, Withdrawals, 1,
            apply_proposals(Info, attest_deposits(Info, St(Cfg))))),
        {maps:get(chain_sigs, S), [K || {K, _} <- maps:get(committee, S)], maps:get(deposits, S)}
    end,
    % PUSD: Base signed and certified released, the Arweave withdrawal neither.
    {PusdSigs, PusdPlans, PusdDeposits} = Run(Pusd),
    ?assertEqual([<<"1">>], maps:keys(maps:get(withdrawal, PusdSigs))),
    ?assertEqual([<<"base">>], maps:keys(maps:get(<<"4">>, maps:get(proposal, PusdSigs)))),
    ?assertEqual([<<"apply:5">>, <<"released:1">>], lists:sort(PusdPlans)),
    ?assertEqual(#{}, PusdDeposits),
    % PAR: no signature of any kind, and only the membership certificate.
    {ParSigs, ParPlans, ParDeposits} = Run(Par),
    ?assertEqual(#{ withdrawal => #{}, proposal => #{} }, ParSigs),
    ?assertEqual([<<"apply:5">>], ParPlans),
    ?assertEqual(#{}, ParDeposits).

two_roots_test_() ->
    {timeout, 60, fun two_roots/0}.

%% The `start' hook runs one loop per root, each serving its own status and
%% chain signatures under `root=', and a nudge reaches both.
two_roots() ->
    hb:init(),
    stop_loop(),
    Opts = ao_test_opts(),
    Dir = <<"/tmp/bridge-two-roots-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>>,
    [P1, P2] = [hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, 2)],
    Shared = maps:remove(<<"pusd">>, (ao_test_cfg(P1, Dir))#{
        <<"scheduler-url">> => <<"http://127.0.0.1:1">>, <<"interval">> => 600000,
        <<"replica-dir">> => <<Dir/binary, "/replica">>,
        <<"base">> => #{ <<"rpc">> => <<"http://127.0.0.1:2">> } }),
    NodeOpts = Opts#{ <<"bridge">> => Shared#{ <<"roots">> => [#{ <<"pusd">> => P1 },
        #{ <<"pusd">> => P2, <<"chains">> => [<<"arweave">>] }] } },
    Node = hb_http_server:start_node(NodeOpts#{
        <<"on">> => #{ <<"start">> => #{ <<"device">> => <<"bridge-attestor@1.0">> } } }),
    Get = fun(Path) ->
        case hb_http:get(Node, Path, Opts) of
            {ok, Res} -> {ok, hb_json:decode(hb_maps:get(<<"body">>, Res, Res, Opts))};
            Error -> Error
        end
    end,
    try
        % PUSD's loop runs Base; PAR's runs no chain at all.
        {ok, Status2} = until_ok(fun() -> Get(<<"/~bridge-attestor@1.0/status?root=", P2/binary>>) end, 50),
        ?assertMatch(#{ <<"pusd">> := P2 }, Status2),
        ?assertEqual([<<"scheduler-url">>], maps:keys(maps:get(<<"rpcs">>, Status2))),
        {ok, Status1} = until_ok(fun() -> Get(<<"/~bridge-attestor@1.0/status?root=", P1/binary>>) end, 50),
        ?assertMatch(#{ <<"pusd">> := P1, <<"rpcs">> := #{ <<"base">> := <<"127.0.0.1">> } }, Status1),
        ?assertMatch({ok, #{ <<"pusd">> := P1 }}, Get(<<"/~bridge-attestor@1.0/status">>)),
        % One identity: both roots serve the keys of the one keys file.
        {ok, Keys} = Get(<<"/~bridge-attestor@1.0/keys">>),
        ?assertEqual({ok, Keys}, Get(<<"/~bridge-attestor@1.0/keys?root=", P2/binary>>)),
        [L1, L2] = [hb_name:lookup(loop_name(S)) || S <- [1, 2]],
        ?assert(is_pid(L1) andalso is_pid(L2) andalso L1 =/= L2),
        ?assertMatch({ok, _}, nudge(#{}, #{}, NodeOpts))
    after
        stop_loop(),
        case hb_name:lookup(loop_name(2)) of
            Pid when is_pid(Pid) -> hb_name:unregister(loop_name(2)), stop_and_wait(Pid);
            _ -> ok
        end
    end,
    ?assertMatch({error, _}, served(2, status)).

%% Withdrawal ids are each root's own (both count from 1), so a chain
%% signature is served from the named root's row only, and a certificate is
%% endorsed by the loop of the root it targets.
chain_sig_by_root_test() ->
    stop_loop(),
    [P1, P2] = [hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, 2)],
    Opts = #{ <<"bridge">> => #{ <<"scheduler-url">> => <<"http://s">>,
        <<"roots">> => [#{ <<"pusd">> => P1 }, #{ <<"pusd">> => P2, <<"chains">> => [<<"arweave">>] }] } },
    ?assertEqual(1, root_slot(#{}, Opts)),
    ?assertEqual(2, root_slot(#{ <<"root">> => P2 }, Opts)),
    ?assertEqual(1, root_slot(<<"unknown">>, Opts)),
    Parent = self(),
    Owner = spawn(fun() ->
        publish_chain_sigs(#{ slot => 2, me => <<"me">>,
            chain_sigs => #{ withdrawal => #{ <<"1">> => <<"0xpar">> }, proposal => #{} } }),
        % A loop serves the root it attests now, which a follow may have moved.
        serve(2, {status, #{ <<"pusd">> => <<"successor">> }}),
        Parent ! served,
        receive stop -> ok end
    end),
    receive served -> ok after 2000 -> error(not_served) end,
    try
        {ok, #{ <<"body">> := Body }} = chain_sig(#{}, #{ <<"withdrawal">> => <<"1">>, <<"root">> => P2 }, Opts),
        ?assertMatch(#{ <<"sig">> := <<"0xpar">> }, hb_json:decode(Body)),
        ?assertMatch({error, #{ <<"status">> := 404 }}, chain_sig(#{}, #{ <<"withdrawal">> => <<"1">> }, Opts)),
        ?assertEqual(2, root_slot(<<"successor">>, Opts)),
        % PUSD's certificate is checked against PUSD's loop's snapshot (it has
        % none yet); PAR's (no loop in its slot) is not.
        Pusd = spawn(fun() -> receive stop -> ok end end),
        hb_name:register(?NAME, Pusd),
        Wallet = ar_wallet:new(),
        Cert = fun(Root) -> hb_message:commit(#{ <<"target">> => Root, <<"action">> => <<"Transfer">> },
            #{ <<"priv-wallet">> => Wallet }, <<"ans104@1.0">>) end,
        ?assertEqual({error, <<"The bridge loop is not running on this node">>},
            root_endorse(#{}, #{ <<"certificate">> => Cert(P2) }, Opts)),
        ?assertEqual({error, <<"Verified root state is not available">>},
            root_endorse(#{}, #{ <<"certificate">> => Cert(P1) }, Opts))
    after
        stop_loop(),
        stop_and_wait(Owner)
    end.
