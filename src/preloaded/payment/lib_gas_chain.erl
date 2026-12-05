%%% @doc Gas chains (paralith-mono docs/plans/GAS_CHAIN_BILLING.md): which
%%% chain each computed slot belongs to, what of each chain is in flight, and
%%% what a chain cost when it is released.
%%%
%%% `gas-ledger@1.0' charges a chain at its scheduler hook. This library is
%%% the part the worker and the deliverer drive as well, so it lives on the
%%% ledger's ETS instance (`lib_gas_ledger') and is a library of every device
%%% that computes or delivers. It never starts an instance: on a node whose
%%% ledger is not running it does nothing.
%%%
%%% A process never names a chain. The hook records the chain of each message
%%% it allows (`cpend', by `assignment_key/2'), the worker maps the slot that
%%% computes it to that chain (`computed/5', `cslot'), and the hook finds a
%%% delivery's chain from the `from-process' and `from-slot' this node's
%%% deliverer stamped.
%%%
%%% A chain is released when nothing of it is in flight: +1 for its first
%%% assignment, -1 when a slot of it is computed with no outbox, +N-1 when the
%%% deliverer loads a computed slot's N outbox entries, -1 when an entry
%%% leaves for another node or is finished without an assignment; a hop
%%% assigned here is -1 for its entry and +1 for its assignment. What is left
%%% of the hold goes back to the payer, and the chain is recorded for
%%% `/chains' and the estimate. A chain idle for `?IDLE_MS' is released too.
%%% Chain state is in memory: a restart releases every hold.
-module(lib_gas_chain).
-export([mode/1, ledger/1, assignment_key/2, origin_key/5, sig_key/2]).
-export([computed/5, slot_loaded/4, entry_done/3, sweep/2]).
-export([touch/3, fly/4, release/4, recent/2, decayed/2]).
-include("include/hb.hrl").

%% How long a slot's chain is remembered for its outbox, a chain with no
%% activity is held before it is released, the idle sweep's period, and how
%% many released chains are kept for `/chains'.
-define(CHAIN_MS, 3600 * 1000).
-define(IDLE_MS, 600000).
-define(SWEEP_MS, 30000).
-define(RECENT, 1000).

%% @doc `gas_chain_mode': `off', `shadow' or `enforce'.
mode(Opts) ->
    case hb_opts:get(gas_chain_mode, <<"off">>, Opts) of
        M when M == shadow; M == <<"shadow">> -> shadow;
        M when M == enforce; M == <<"enforce">> -> enforce;
        _ -> off
    end.

%% @doc The ledger chains are kept on: their own (`<<"chain">>': a binary, as
%% every new durable row's key is, since an older build reads rows back with
%% binary_to_term(.., [safe]), which refuses an atom it has never seen) in
%% shadow, so that
%% they never touch the balances in force, and the gas mode's in enforce.
ledger(Opts) ->
    case mode(Opts) of
        shadow -> <<"chain">>;
        _ ->
            case hb_opts:get(gas_mode, <<"shadow">>, Opts) of
                M when M == enforce; M == <<"enforce">> -> real;
                _ -> shadow
            end
    end.

%%% Names

%% @doc What names an assignment when its slot is computed, as the hook named
%% it: a message the door admitted from this node's own deliverer
%% (`admit-policy' `local') by its admitted origin, anything else by its
%% signature IDs.
assignment_key(Assignment, Opts) ->
    NoHash = Opts#{ <<"hashpath">> => ignore },
    Get = fun(K) -> hb_maps:get(K, Assignment, undefined, NoHash) end,
    Body =
        case Get(<<"body">>) of
            B when is_map(B) -> B;
            undefined -> Assignment;
            Link -> hb_cache:ensure_loaded(Link, Opts)
        end,
    case Get(<<"admit-policy">>) of
        <<"local">> ->
            origin_key(Get(<<"admit-process">>), Get(<<"admit-slot">>),
                Get(<<"admit-outbox-key">>), Body, Opts);
        _ -> sig_key(Body, Opts)
    end.

%% @doc A delivery's origin: its sending process, slot and outbox key.
origin_key(P, S, K, Msg, Opts) when is_binary(P), K =/= undefined ->
    try {origin, key(hb_util:human_id(P)), int(S), hb_util:bin(K)}
    catch _:_ -> sig_key(Msg, Opts)
    end;
origin_key(_, _, _, Msg, Opts) -> sig_key(Msg, Opts).

%% @doc A message's signature IDs, as the scheduler keys them.
sig_key(Msg, Opts) ->
    Comms = hb_cache:ensure_all_loaded(hb_maps:get(<<"commitments">>, Msg, #{}, Opts), Opts),
    {sig, lists:sort([hb_util:human_id(ID) || {ID, C} <- maps:to_list(Comms), is_map(C),
        is_map_key(<<"committer">>, C)])}.

%%% The worker and the deliverer

%% @doc A slot of `ProcID' was computed (`dev_process'), before it is stored:
%% the slot belongs to the chain its assignment was allowed in. A slot with
%% no outbox ends its part of the chain here; one with an outbox, when the
%% deliverer loads it (`slot_loaded/4'). Not for a rebuild of old slots, or a
%% computation that delivers nothing (a bridge replica).
computed(ProcID, Slot, Assignment, HasOutbox, Opts) ->
    safely(Opts, fun(I, L) ->
        Skip =
            maps:is_key(<<"history-job">>, Opts) orelse
                hb_opts:get(<<"process-delivery">>, true, Opts) == false,
        case Skip of
            true -> ok;
            false ->
                P = key(hb_util:human_id(ProcID)),
                Pending = {cpend, L, P, assignment_key(Assignment, Opts)},
                case lib_gas_ledger:cache_get(I, Pending) of
                    {ok, CId} ->
                        lib_gas_ledger:cache_delete(I, Pending),
                        lib_gas_ledger:cache_put(I, {cslot, L, P, int(Slot)}, CId, ?CHAIN_MS),
                        case HasOutbox of
                            true -> touch(I, L, CId);
                            false -> fly(I, L, CId, -1)
                        end;
                    not_found -> ok
                end
        end
    end).

%% @doc The deliverer loaded a slot's outbox, `Live' of whose entries have a
%% target. Once per slot.
slot_loaded(ProcID, Slot, Live, Opts) ->
    safely(Opts, fun(I, L) ->
        P = key(hb_util:human_id(ProcID)),
        case lib_gas_ledger:cache_get(I, {cslot, L, P, Slot}) of
            {ok, CId} ->
                lib_gas_ledger:cache_insert_new(I, {cloaded, L, P, Slot}, true, ?CHAIN_MS)
                    andalso fly(I, L, CId, Live - 1);
            not_found -> ok
        end
    end).

%% @doc An outbox entry of a slot was finished without an assignment (a
%% target that does not exist, a refusal for good, a chain that ended).
entry_done(ProcID, Slot, Opts) ->
    safely(Opts, fun(I, L) ->
        case lib_gas_ledger:cache_get(I, {cslot, L, key(hb_util:human_id(ProcID)), Slot}) of
            {ok, CId} -> fly(I, L, CId, -1);
            not_found -> ok
        end
    end).

%% Chains off, or no ledger running: nothing. Never a crash on the
%% computing or delivering path.
safely(Opts, Fun) ->
    case mode(Opts) of
        off -> ok;
        _ ->
            case lib_gas_ledger:running(Opts) of
                undefined -> ok;
                I ->
                    try Fun(I, ledger(Opts)), ok
                    catch Class:Reason:Stack ->
                        ?event(gas_ledger, {chain_crash, Class, Reason, {trace, Stack}}),
                        ok
                    end
            end
    end.

%% @doc Release the chains idle for `?IDLE_MS', at most once per `?SWEEP_MS'
%% (the ledger owner's tick).
sweep(I, Opts) ->
    case mode(Opts) =/= off andalso
            lib_gas_ledger:cache_insert_new(I, chain_sweep, true, ?SWEEP_MS) of
        true ->
            L = ledger(Opts),
            Cutoff = now_ms() - ?IDLE_MS,
            Idle = lib_gas_ledger:select(I, [{{{L, cseen, '$1'}, '$2'}, [{'<', '$2', Cutoff}], ['$1']}]),
            lists:foreach(fun(CId) -> release(I, L, CId, idle) end, Idle);
        false -> ok
    end.

%%% In flight

touch(I, L, CId) -> lib_gas_ledger:put(I, {L, cseen, CId}, now_ms()).

%% @doc Change what of a chain is in flight; at nothing, release it.
fly(I, L, CId, Delta) ->
    case lib_gas_ledger:bump(I, {L, cfly, CId}, Delta) of
        N when is_integer(N), N =< 0 -> release(I, L, CId, quiet);
        N when is_integer(N) -> touch(I, L, CId);
        undefined -> ok
    end.

%% @doc Release a chain once: what is left of its hold goes back to the
%% payer, and the chain is recorded.
release(I, L, CId, Reason) ->
    case lib_gas_ledger:take_row(I, {L, chain, CId}) of
        undefined -> ok;
        Info = #{ payer := Payer, reserved := Reserved } ->
            Take =
                fun(K) ->
                    case lib_gas_ledger:take_row(I, K) of
                        undefined -> 0;
                        V -> V
                    end
                end,
            Left = Take({L, cleft, CId}),
            Drawn = Take({L, cdrawn, CId}),
            Backed = Take({L, cbacked, CId}),
            % In shadow, what the chain cost past where enforce would have ended it.
            Beyond = Take({L, cbeyond, CId}),
            _ = Take({L, cfly, CId}),
            _ = Take({L, cseen, CId}),
            Fwd =
                [
                    {Loc, U}
                ||
                    {{_, _, _, Loc}, U} <-
                        lib_gas_ledger:select(I, [{{{L, cfwd, CId, '_'}, '_'}, [], ['$_']}])
                ],
            [lib_gas_ledger:delete(I, {L, cfwd, CId, Loc}) || {Loc, _} <- Fwd],
            case {Payer, Reserved} of
                {{_, Account}, true} when Left > 0 ->
                    lib_gas_ledger:sub(I, {L, held, Account}, Left);
                _ -> ok
            end,
            record(I, L, CId, Info#{ beyond => Beyond }, Drawn, Backed, Fwd, Reason)
    end.

%% A released chain: one of the last `?RECENT' for `/chains', and a line of
%% its root's `(process, Action)' rollup and estimate. A chain whose root
%% this node never saw (`orphan') has neither.
record(I, L, CId, Info, Drawn, Backed, Fwd, Reason) ->
    #{ process := P, display := Display, action := A0, estimate := Est, limit := Limit,
        ended := Ended, payer := Payer } = Info,
    A = case A0 of undefined -> <<>>; _ -> A0 end,
    Beyond = maps:get(beyond, Info, 0),
    % The chain's whole cost: drawn from its hold, paid by backers, and (in
    % shadow) what ran past where enforce would have stopped it. The estimate
    % learns from this, so a chain's default hold grows to what it costs.
    Cost = Drawn + Backed + Beyond,
    N = lib_gas_ledger:add(I, {L, crecent_n}, 1),
    lib_gas_ledger:put(I, {L, crec, N rem ?RECENT},
        #{
            <<"chain">> => CId,
            <<"process">> => Display,
            <<"action">> => A,
            <<"payer">> => payer_name(Payer),
            <<"estimate">> => Est,
            <<"held">> => Limit,
            <<"drawn">> => Drawn,
            <<"backed">> => Backed,
            <<"would-draw">> => Cost,
            <<"would-end-at">> => maps:get(ended_at, Info, null),
            <<"forwarded">> => maps:from_list(Fwd),
            <<"ended">> => case Ended of false -> null; _ -> atom_to_binary(Ended) end,
            <<"released">> => atom_to_binary(Reason),
            <<"at">> => now_ms()
        }),
    case maps:get(orphan, Info, false) of
        true -> ok;
        false ->
            Add = fun(F, V) -> lib_gas_ledger:add(I, {L, <<"acc">>, P, A, F}, V) end,
            Add(<<"chains">>, 1),
            Add(<<"drawn">>, Cost),
            Add(<<"overruns">>, case Backed > 0 orelse Ended =/= false of true -> 1; false -> 0 end),
            Add(<<"overrun_units">>, Backed),
            Add(<<"beyond">>, Beyond),
            Add(<<"ended">>, case Ended of false -> 0; _ -> 1 end),
            % Against the estimate in force when the chain began: what
            % `/chains' says is wrong.
            Add(<<"over_estimate">>, case Cost > Est of true -> 1; false -> 0 end),
            Add(<<"over_estimate_units">>, max(0, Cost - Est)),
            Cost > lib_gas_ledger:get(I, {L, <<"accmax">>, P, A}, 0)
                andalso lib_gas_ledger:put(I, {L, <<"accmax">>, P, A}, Cost),
            lib_gas_ledger:put(I, {L, <<"accname">>, P, A}, Display),
            update_estimate(I, L, P, A, Cost, [Loc || {Loc, _} <- Fwd])
    end,
    metric(I, gas_chain_released_total, [Reason], 1).

payer_name({Display, _}) -> Display;
payer_name(free) -> <<"free">>;
payer_name(_) -> null.

%% The estimate for a `(process, Action)': the most a chain of it cost,
%% halving each day since. The nodes its chains forwarded to are kept with it.
update_estimate(I, L, P, A, Cost, Locs) ->
    Now = now_ms(),
    Old = decayed(lib_gas_ledger:get(I, {L, <<"est">>, P, A}, undefined), Now),
    lib_gas_ledger:put(I, {L, <<"est">>, P, A}, {max(Cost, Old), Now}),
    case Locs of
        [] -> ok;
        _ ->
            Known = lib_gas_ledger:get(I, {L, <<"estnodes">>, P, A}, []),
            case lists:usort(Locs ++ Known) of
                Known -> ok;
                New -> lib_gas_ledger:put(I, {L, <<"estnodes">>, P, A}, New)
            end
    end.

%% @doc An estimate row at `Now': its units, halved for each day since.
decayed({Units, At}, Now) when is_integer(Units) ->
    round(Units * math:pow(0.5, max(0, Now - At) / 86400000));
decayed(_, _) -> 0.

%% @doc The released chains kept for `/chains', newest first.
recent(I, L) ->
    Last = lib_gas_ledger:get(I, {L, crecent_n}, 0),
    [
        S
    ||
        K <- lists:seq(Last, max(1, Last - ?RECENT + 1), -1),
        is_map(S = lib_gas_ledger:get(I, {L, crec, K rem ?RECENT}, undefined))
    ].

%%% Values

metric(I, Name, Labels, Value) ->
    case lib_gas_ledger:cache_get(I, metrics) of
        {ok, true} -> hb_prometheus:inc(counter, Name, [hb_util:bin(X) || X <- Labels], Value);
        _ -> ok
    end.

key(V) when is_binary(V) -> string:lowercase(hb_util:committer_address(V));
key(V) -> key(hb_util:bin(V)).

int(N) when is_integer(N) -> N;
int(B) when is_binary(B) -> binary_to_integer(string:trim(B));
int(F) when is_float(F), F == trunc(F) -> trunc(F);
int(V) -> throw({not_an_integer, V}).

now_ms() -> erlang:system_time(millisecond).
