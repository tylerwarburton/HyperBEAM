%%% @doc Gas chains (paralith-mono docs/plans/GAS_CHAIN_BILLING.md): which
%%% chain each computed slot belongs to, what of each chain is in flight, and
%%% what a chain cost when it is released.
%%%
%%% `gas-ledger@1.0' charges a chain at its scheduler hook. This library is
%%% the part the worker and the deliverer drive as well, so it lives on the
%%% ledger's ETS instance (`lib_gas_ledger') and is a library of every device
%%% that computes or delivers. With chains off it does nothing; with them on
%%% it starts the node's ledger, with the node's options, if nothing has yet
%%% (`instance/1').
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
%%% that left for another node lands there or ends, or one is finished
%%% without an assignment; a hop assigned here is -1 for its entry and +1 for
%%% its assignment. A hop that left stays in flight while its node makes it
%%% wait (`awaiting-settlement', an unverified push), so the chain parks
%%% rather than releases (paralith-mono LEDGERS_V3.md 12.6). What is left
%%% of the hold goes back to the payer, and the chain is recorded for
%%% `/chains' and the estimate. A chain idle for `?IDLE_MS' is released too
%%% if nothing of it is in flight, else parked (`idle/3').
%%%
%%% Everything that says what a chain is and which chain a message belongs
%%% to is a durable row, so a restart loses track of nothing: the chain (its
%%% payer and hold), what it has drawn, what is in flight, and its membership
%%% (`cpend', `cslot', `cloaded'). Every such row is keyed and valued with
%%% binaries, integers and booleans only: an older build reads rows back with
%%% binary_to_term(.., [safe]), which refuses an atom it has never seen. A
%%% membership row names its chain's payer too, so a message of a chain
%%% released while it waited (idle) is still its payer's. A `cpend' row goes
%%% when its slot is computed, a `cslot' row when the last entry of its
%%% slot's outbox is assigned or finished, and a released chain's rows with
%%% it (from the store too): the rows are bounded by what is in flight.
-module(lib_gas_chain).
-export([mode/1, ledger/1, assignment_key/2, origin_key/5, sig_key/2]).
-export([computed/5, slot_loaded/4, entry_done/3, sweep/2]).
-export([touch/3, fly/4, release/4, recent/2, decayed/2]).
-export([new_id/0, pend/5, slot_chain/4, slot_entry/4, estimate/4, update_estimate/7, update_estimate/8]).
-export([sent/8, answered/7, refunded/7, entry_finished/5, give_back/6]).
-export([awaiting/2, settlement/2, admission_id/3, root_price/2, root_units/3]).
-export([stamp/4, forward_units/6, peer_base/1, peer_status/3, class_price/3, prices/1]).
-export([token_root/3, with_roots/3, verdict/2]).
-export([estimate_path/2]).
-include("include/hb.hrl").

%% How long a chain with no activity is held before it is released, the
%% idle sweep's period, and how many released chains are kept for `/chains'.
-define(IDLE_MS, 600000).
%% How long a worker or deliverer waits for the node to be able to start its
%% ledger, at boot, before it goes on without one (`instance/1').
-define(LEDGER_WAIT_MS, 600000).
-define(SWEEP_MS, 30000).
%% The most rows of one kind a sweep visits; one with more to visit runs again
%% at the next tick, from where it stopped (`sweep/2').
-define(SWEEP_BATCH, 5000).
-define(SWEEP_CONT_MS, 600000).
-define(RECENT, 1000).
%% A membership row whose chain is gone is kept this long for its slot's
%% remaining entries (`slot_entry/4' removes it as soon as they are done):
%% only a row the deliverer never finished is removed by age.
-define(MEMBER_MS, 86400000).
%% The estimate's samples (`update_estimate/7'): one per payer per window,
%% at most `?SAMPLES' payers, each kept `?SAMPLE_MS'; the estimate is their
%% `?PERCENTILE'th percentile. How often unused estimates are pruned.
-define(WINDOW_MS, 86400000).
-define(SAMPLE_MS, 7 * 86400000).
-define(SAMPLES, 32).
-define(PERCENTILE, 90).
-define(PRUNE_MS, 3600000).
%% How long a peer's answer (its gas status, an estimate) is kept, and how
%% soon a question that got none is asked again.
-define(PEER_MS, 600000).
-define(PEER_RETRY_MS, 30000).
%% A peer's estimate moves as the peer learns what the chains forwarded to it
%% cost: it is asked again every `?PEER_RETRY_MS' while chains cross, and the
%% last answer is used meanwhile, for up to a day after the last one.
-define(PEER_EST_MS, 86400000).
-define(BP, 10000).
%% The key a push carries the units its sender forwarded with it under.
-define(FORWARD, <<"gas-forward">>).
%% The key an answer carries the slot it answers under (`stamp/4').
-define(ORIGIN, <<"gas-origin">>).
%% And the outbox key of the hop it answers in that slot (`stamp/4').
-define(ORIGIN_KEY, <<"gas-origin-key">>).
%% And what of the units that hop forwarded its chain did not draw, returned
%% (`stamp/4', `refunded/7').
-define(REFUND, <<"gas-refund">>).
%% How long a peer that answered `awaiting-settlement' is shown as waiting
%% for a settlement (`awaiting/2', `settlement/2').
-define(AWAITING_MS, 600000).
%% The `root' class (`root_price/2'): this node's own carrier fee at the
%% AR/USD of `gas_root_usd_source', plus `gas_root_margin_bp'. Asked again
%% every `?ROOT_ASK_MS'; an answer is used for `?ROOT_TTL_MS'.
-define(ROOT_ASK_MS, 600000).
-define(ROOT_TTL_MS, 6 * 3600000).
-define(ROOT_USD_SOURCE, <<"https://api.coinbase.com/v2/prices/AR-USD/spot">>).
-define(ROOT_MARGIN_BP, 2000).

%% The membership rows: which chain a message, or a computed slot, is of; and
%% which chain a hop that left for another node was of, for its answers.
-define(MEMBERSHIP, [<<"cpend">>, <<"cslot">>, <<"cloaded">>]).
-define(SENT, <<"csent">>).
-define(ANSWERED, <<"canswered">>).
%% A hop that left, by its slot and outbox key, and the answer that claimed it.
-define(SENT_HOP, <<"csenthop">>).
-define(ANSWERED_HOP, <<"canswerhop">>).
%% The refund an answer carried that this node credited, by the hop it
%% answers: credited once (`refunded/7').
-define(REFUNDED_HOP, <<"crefundhop">>).
%% What a capped chain's answer returned, fixed when it is first signed
%% (`refund/3'), by chain.
-define(REFUND_FIXED, <<"crefund">>).
%% A hop that left for another node, by its entry: it drew its units once,
%% and its +1 is closed once, when its entry lands or ends
%% (`entry_finished/5').
-define(DEPARTED, <<"cdepart">>).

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

%% @doc A new chain's id: unique across restarts (the time it began, and a
%% count within that millisecond), and below 2^53, so a JSON reader keeps it.
new_id() ->
    erlang:system_time(millisecond) * 4096
        + erlang:unique_integer([positive, monotonic]) rem 4096.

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

%% @doc The ID the scheduler indexes an admitted outbox entry under besides
%% its signatures, as `dev_scheduler_admission:ids/2' computes it from the
%% entry's `from-process', `from-slot' and `from-outbox-key': the same entry
%% signed again is the same message there (409). A device's module cannot be
%% called from another device, so it is computed here the same way.
admission_id(P, Slot, Key) ->
    hb_util:human_id(
        crypto:hash(sha256,
            <<"admit\n", (hb_util:human_id(P))/binary, "\n",
                (hb_util:bin(int(Slot)))/binary, "\n", (hb_util:bin(Key))/binary>>)).

%% A name as a row key: its digest, a binary.
akey(AKey) -> crypto:hash(sha256, term_to_binary(AKey, [deterministic])).

%%% Membership

%% @doc A message the hook allowed is of chain `CId' until its slot is
%% computed. The row names the chain's payer as well.
pend(I, L, P, AKey, CId) ->
    lib_gas_ledger:put(I, {L, <<"cpend">>, P, akey(AKey)}, member(I, L, CId)).

%% A capped chain's row names the process and slot whose push started it
%% (`origin', `origin-slot'), so its answers go home (`stamp/4').
member(I, L, CId) ->
    Info =
        case lib_gas_ledger:get(I, {L, <<"chain">>, CId}, undefined) of
            #{ <<"payer">> := _, <<"account">> := _ } = Row -> Row;
            _ -> #{ <<"payer">> => null, <<"account">> => null }
        end,
    #{ <<"chain">> => CId, <<"payer">> => maps:get(<<"payer">>, Info),
        <<"account">> => maps:get(<<"account">>, Info),
        <<"capped">> => maps:get(<<"capped">>, Info, false) == true,
        <<"clearing">> => maps:get(<<"clearing">>, Info, false) == true,
        <<"origin">> => maps:get(<<"origin">>, Info, null),
        <<"origin-slot">> => maps:get(<<"origin-slot">>, Info, null),
        <<"origin-key">> => maps:get(<<"origin-key">>, Info, null),
        <<"at">> => now_ms() }.

%% @doc The chain a computed slot of `P' belongs to: `{ok, CId, Payer}' with
%% `Payer' `{Display, Account}', `free', `none', or `capped' (a chain another
%% node forwarded units to, which nothing past them may pay), or `not_found'.
slot_chain(I, L, P, Slot) ->
    of_member(lib_gas_ledger:get(I, {L, <<"cslot">>, P, Slot}, undefined)).

of_member(#{ <<"chain">> := CId } = M) when is_integer(CId) ->
    Payer =
        case M of
            #{ <<"capped">> := true } -> capped;
            #{ <<"payer">> := <<"free">> } -> free;
            #{ <<"payer">> := D, <<"account">> := A } when is_binary(D), is_binary(A) ->
                {D, A};
            _ -> none
        end,
    {ok, CId, Payer};
of_member(_) -> not_found.

%% @doc A hop of chain `CId', entry `Key' of slot `Slot' of `P', left for
%% `Target' on another node. Kept as long as a membership row is, so that the
%% message `Target' sends back naming that hop (`answered/7') is this chain's.
%% The row by slot is for an answer from a build that names no outbox key.
%% The row by hop also keeps what the hop forwarded (`units'), to which node
%% (`node') and under whose signature (`account', the clearing account its
%% node debits): what an answer may return of it (`refunded/7').
sent(I, L, P, Slot, Key, Target, CId, #{ units := Units, node := Node, account := Account }) ->
    Member = member(I, L, CId),
    lib_gas_ledger:put(I, {L, ?SENT, P, int(Slot), Target}, Member),
    is_binary(Key) andalso
        lib_gas_ledger:put(I, {L, ?SENT_HOP, P, int(Slot), Key},
            Member#{ <<"to">> => Target, <<"units">> => Units, <<"node">> => null_if(Node),
                <<"signer">> => null_if(Account) }),
    ok.

null_if(undefined) -> null;
null_if(V) -> V.

%% @doc An answer to hop `Key' of slot `Slot' of `P' returned `Asked' of what
%% the hop forwarded: `{ok, Units, Account, Clearing}' the first time, with
%% `Units' at most what the hop forwarded and `Account' and `Clearing' who
%% paid the hop's chain (`give_back/6'), else `none' (no refund, a hop not
%% held here, or one already credited). What is returned is credited once
%% per hop, whatever number of times its answer is offered. It lowers what
%% this node owes the hop's node (`refpeer', `settlement/2').
refunded(_I, _L, _P, _Slot, undefined, _Asked, _Sender) -> none;
refunded(_I, _L, _P, _Slot, _Key, Asked, _Sender) when not is_integer(Asked); Asked =< 0 -> none;
refunded(I, L, P, Slot, Key, Asked, Sender) ->
    case lib_gas_ledger:get(I, {L, ?SENT_HOP, P, Slot, Key}, undefined) of
        #{ <<"to">> := Sender, <<"units">> := Forwarded, <<"chain">> := CId } = Sent
                when is_integer(Forwarded), Forwarded > 0 ->
            Units = min(Asked, Forwarded),
            Row = #{ <<"chain">> => CId, <<"at">> => now_ms(), <<"units">> => Units },
            case lib_gas_ledger:insert_new(I, {{L, ?REFUNDED_HOP, P, Slot, Key}, Row}) of
                true ->
                    Node = maps:get(<<"node">>, Sent, null),
                    is_binary(Node) andalso
                        lib_gas_ledger:add(I,
                            {L, <<"refpeer">>, Node, maps:get(<<"signer">>, Sent, null)}, Units),
                    {ok, Units, maps:get(<<"account">>, Sent, null),
                        maps:get(<<"clearing">>, Sent, false) == true};
                false -> none
            end;
        _ -> none
    end.

%% @doc The chain whose hop `Key' of slot `Slot' of `P' went to `Sender' on
%% another node, as `slot_chain/4' gives it: what the answer from `Sender'
%% naming that hop is drawn from. One hop, one answer: the first message
%% (`AKey') claims the hop, and only that message is answered by it again (a
%% retry); any other is `taken'. A slot that sent many hops to one process (a
%% vault paying out a batch) has as many answers. `not_found' when no such hop
%% is known here (never sent, or sent longer ago than its row is kept).
%% `Key' `undefined': an answer from a build that names no outbox key, claimed
%% by its slot.
answered(I, L, P, Slot, undefined, Sender, AKey) ->
    claim(I, lib_gas_ledger:get(I, {L, ?SENT, P, Slot, Sender}, undefined),
        {L, ?ANSWERED, P, Slot, Sender}, AKey);
answered(I, L, P, Slot, Key, Sender, AKey) ->
    case lib_gas_ledger:get(I, {L, ?SENT_HOP, P, Slot, Key}, undefined) of
        #{ <<"to">> := Sender } = Sent -> claim(I, Sent, {L, ?ANSWERED_HOP, P, Slot, Key}, AKey);
        _ -> not_found
    end.

claim(I, #{ <<"chain">> := CId } = Sent, Claim, AKey) ->
    Mine = akey(AKey),
    case lib_gas_ledger:insert_new(I, {Claim, #{ <<"chain">> => CId, <<"at">> => now_ms(),
            <<"answer">> => Mine }}) of
        true -> of_member(Sent);
        false ->
            case lib_gas_ledger:get(I, Claim, undefined) of
                #{ <<"answer">> := Mine } -> of_member(Sent);
                _ -> taken
            end
    end;
claim(_I, _Sent, _Claim, _AKey) -> not_found.

%% @doc An entry of slot `Slot' of `P' was assigned, left, or finished: when
%% none of the slot's entries is left, its membership rows go.
slot_entry(I, L, P, Slot) ->
    Loaded = {L, <<"cloaded">>, P, Slot},
    case lib_gas_ledger:bump(I, Loaded, -1) of
        N when is_integer(N), N =< 0 ->
            lib_gas_ledger:remove(I, Loaded),
            lib_gas_ledger:remove(I, {L, <<"cslot">>, P, Slot});
        _ -> ok
    end.

%%% The worker and the deliverer

%% @doc A slot of `ProcID' was computed (`dev_process'), before it is stored:
%% the slot belongs to the chain its assignment was allowed in. A slot with
%% no outbox ends its part of the chain here; one with an outbox, when the
%% deliverer loads it (`slot_loaded/4'). Not for a rebuild of old slots, or a
%% computation that delivers nothing (a bridge replica).
%%
%% A rebuild or a replica never touches the ledger, not even to find it: a
%% bridge replica computes PUSD in its own isolated stores at boot, and in
%% rc8.3 its compute started the node's ledger on those stores (2026-12-08).
computed(ProcID, Slot, Assignment, HasOutbox, Opts) ->
    Skip =
        maps:is_key(<<"history-job">>, Opts) orelse
            hb_opts:get(<<"process-delivery">>, true, Opts) == false,
    Skip orelse safely(Opts, fun(I, L) ->
        P = key(hb_util:human_id(ProcID)),
        Pending = {L, <<"cpend">>, P, akey(assignment_key(Assignment, Opts))},
        case lib_gas_ledger:take_row(I, Pending) of
            #{ <<"chain">> := CId } = Member when HasOutbox ->
                lib_gas_ledger:put(I, {L, <<"cslot">>, P, int(Slot)},
                    Member#{ <<"at">> => now_ms() }),
                touch(I, L, CId);
            #{ <<"chain">> := CId } -> fly(I, L, CId, -1);
            _ -> ok
        end
    end),
    ok.

%% @doc The deliverer loaded a slot's outbox, `Live' of whose entries have a
%% target. Once per slot, across restarts.
slot_loaded(ProcID, Slot, Live, Opts) ->
    safely(Opts, fun(I, L) ->
        P = key(hb_util:human_id(ProcID)),
        case slot_chain(I, L, P, Slot) of
            {ok, CId, _} ->
                % The entries left of the slot (`slot_entry/4').
                case lib_gas_ledger:insert_new(I, {{L, <<"cloaded">>, P, Slot}, Live}) of
                    true when Live =< 0 ->
                        fly(I, L, CId, Live - 1),
                        lib_gas_ledger:remove(I, {L, <<"cloaded">>, P, Slot}),
                        lib_gas_ledger:remove(I, {L, <<"cslot">>, P, Slot});
                    true -> fly(I, L, CId, Live - 1);
                    false -> ok
                end;
            not_found -> ok
        end
    end).

%% @doc An outbox entry of a slot was finished without an assignment (a
%% target that does not exist, a refusal for good, a chain that ended).
entry_done(ProcID, Slot, Opts) ->
    safely(Opts, fun(I, L) ->
        P = key(hb_util:human_id(ProcID)),
        case slot_chain(I, L, P, Slot) of
            {ok, CId, _} ->
                fly(I, L, CId, -1),
                slot_entry(I, L, P, Slot);
            not_found -> ok
        end
    end).

%% @doc Entry `Key' of slot `Slot' of `ProcID' is finished: assigned
%% (`Terminal' false) or ended for good. An entry that left for another node
%% (`cdepart', `dev_gas_ledger') closes its +1 here, once, whatever number
%% of times it was posted; one that ended for good there also gives back
%% what it forwarded, to its chain's payer, and what this node owes the
%% peer for it. Any other entry ended for good leaves its chain
%% (`entry_done/3').
entry_finished(ProcID, Slot, Key, Terminal, Opts) ->
    safely(Opts, fun(I, L) ->
        P = key(hb_util:human_id(ProcID)),
        case lib_gas_ledger:take_row(I, {L, ?DEPARTED, P, int(Slot), hb_util:bin(Key)}) of
            #{ <<"chain">> := CId } = Row when is_integer(CId), CId > 0 ->
                Terminal andalso unforward(I, L, CId, Row),
                fly(I, L, CId, -1);
            _ when Terminal ->
                case slot_chain(I, L, P, int(Slot)) of
                    {ok, CId, _} ->
                        fly(I, L, CId, -1),
                        slot_entry(I, L, P, int(Slot));
                    not_found -> ok
                end;
            _ -> ok
        end
    end).

%% A hop that left and ended for good at its node was never received there:
%% what it forwarded is owed nobody, and goes back to its chain's payer.
unforward(I, L, CId, Row = #{ <<"units">> := Units }) when is_integer(Units), Units > 0 ->
    case Row of
        #{ <<"node">> := Node } when is_binary(Node) ->
            lib_gas_ledger:sub(I, {L, <<"fwdpeer">>, Node}, Units),
            lib_gas_ledger:sub(I, {L, <<"fwdsign">>, Node, maps:get(<<"signer">>, Row, null)},
                Units),
            lib_gas_ledger:bump(I, {L, <<"cfwd">>, CId, Node}, -Units);
        _ -> ok
    end,
    give_back(I, L, CId, maps:get(<<"account">>, Row, null),
        maps:get(<<"clearing">>, Row, false) == true, Units);
unforward(_I, _L, _CId, _Row) -> ok.

%% @doc Give `Units' chain `CId' drew back to whoever paid them. A chain a
%% clearing account paid (`Clearing'): to its hold while it is held, so its
%% answer can return them further (`refund/3'), else to the clearing
%% account of `Account'. Any other: to its payer `Account', credited in the
%% first token of the pay order, rounded down, and no longer counted as
%% drawn by the chain. `Account' null (a free chain, or one with no payer):
%% nothing.
give_back(I, L, CId, Account, true, Units) when is_binary(Account), is_integer(Units), Units > 0 ->
    case lib_gas_ledger:bump(I, {L, <<"cleft">>, CId}, Units) of
        undefined -> lib_gas_ledger:sub(I, {L, <<"clrused">>, Account}, Units);
        _ -> lib_gas_ledger:bump(I, {L, <<"cdrawn">>, CId}, -Units)
    end,
    Units;
give_back(I, L, CId, Account, false, Units) -> credit_back(I, L, CId, Account, Units);
give_back(_I, _L, _CId, _Account, _Clearing, _Units) -> 0.

credit_back(I, L, CId, Account, Units) when is_binary(Account), is_integer(Units), Units > 0 ->
    case prices(I) of
        #{ order := [T | _], tokens := Tokens } ->
            {Num, Den} =
                case maps:get(T, Tokens, undefined) of
                    #{ rate := Rate } -> Rate;
                    _ -> {1, 1}
                end,
            Credit = Units * Num div Den,
            Credit > 0 andalso lib_gas_ledger:add(I, {L, credit, Account, T}, Credit),
            is_integer(CId) andalso lib_gas_ledger:bump(I, {L, <<"cdrawn">>, CId}, -Units),
            metric(I, gas_chain_units_total, [credited_back], Units),
            Units;
        _ -> 0
    end;
credit_back(_I, _L, _CId, _Account, _Units) -> 0.

%% @doc A peer node answered a hop `402 awaiting-settlement': what this node
%% owes it is shown as waiting (`settlement/2'), so its settlement is sent
%% now rather than at the next period.
awaiting(Location, Opts) ->
    safely(Opts, fun(I, _L) ->
        case peer_base(Location) of
            undefined -> ok;
            Node -> lib_gas_ledger:cache_put(I, {awaiting, Node}, now_ms(), ?AWAITING_MS)
        end
    end).

%% @doc What this node owes the nodes it forwarded units to, and what the
%% nodes that forward units here have paid in, for `/settlement'. `owed':
%% per peer node and the key whose signature it bills (`account', what a
%% settlement names in `GasSettle'): units forwarded, returned by answers,
%% and the difference, the cumulative a settlement carries (`Cumulative').
%% `clearing': per sending key, what settlements credited (the desk's `c'),
%% what the pushes it signed hold or held, what their answers returned, and
%% the room left. Integers, in PUSD units.
settlement(I, L) ->
    Rows = fun(Kind) ->
        lib_gas_ledger:select(I, [{{{L, Kind, '$1', '$2'}, '$3'}, [], [{{'$1', '$2', '$3'}}]}])
    end,
    Refunded = maps:from_list([{{N, A}, V} || {N, A, V} <- Rows(<<"refpeer">>)]),
    Owed =
        [
            #{
                <<"node">> => Node,
                <<"account">> => Account,
                <<"forwarded">> => Fwd,
                <<"refunded">> => maps:get({Node, Account}, Refunded, 0),
                <<"owed">> => Fwd - maps:get({Node, Account}, Refunded, 0),
                <<"waiting">> => lib_gas_ledger:cache_get(I, {awaiting, Node}) =/= not_found
            }
        ||
            {Node, Account, Fwd} <- lists:sort(Rows(<<"fwdsign">>))
        ],
    Single = fun(Kind) ->
        maps:from_list(lib_gas_ledger:select(I,
            [{{{L, Kind, '$1'}, '$2'}, [], [{{'$1', '$2'}}]}]))
    end,
    Used = Single(<<"clrused">>),
    Returned = Single(<<"clrrefund">>),
    Received = Single(<<"rcvpeer">>),
    Accounts =
        lists:usort(maps:keys(Used) ++ lib_gas_ledger:desk_get(I, clearing_accounts, [])),
    Clearing =
        [
            #{
                <<"account">> => Acc,
                <<"credited">> => Credited,
                <<"used">> => maps:get(Acc, Used, 0),
                <<"refunded">> => maps:get(Acc, Returned, 0),
                <<"received">> => maps:get(Acc, Received, 0),
                <<"room">> => Credited - maps:get(Acc, Used, 0)
            }
        ||
            Acc <- Accounts,
            Credited <- [lib_gas_ledger:desk_get(I, {clr, Acc}, 0)]
        ],
    #{ <<"owed">> => Owed, <<"clearing">> => Clearing }.

%%% The `root' class

%% @doc The `root' class price, in PUSD units: what this node's own carrier
%% costs on Arweave now, at AR/USD now, plus a margin (paralith-mono
%% LEDGERS_V3.md section 14, decisions 7 and 8). Asked in the background
%% every `?ROOT_ASK_MS' and used while it is at most `?ROOT_TTL_MS' old;
%% without one, the desk's own `root' class; without that, `undefined'
%% (the caller refuses rather than undercharge).
root_price(I, Opts) ->
    case lib_gas_ledger:cache_insert_new(I, {asking, root_price}, true, ?ROOT_ASK_MS) of
        true ->
            spawn(fun() ->
                case catch live_root_price(Opts) of
                    N when is_integer(N), N > 0 ->
                        lib_gas_ledger:cache_put(I, root_price, N, ?ROOT_TTL_MS);
                    Other -> ?event(gas_ledger, {root_price_unavailable, Other})
                end
            end);
        false -> ok
    end,
    case lib_gas_ledger:cache_get(I, root_price) of
        {ok, N} when is_integer(N), N > 0 -> N;
        _ ->
            case prices(I) of
                #{ classes := #{ <<"root">> := N } } when is_integer(N), N > 0 -> N;
                _ -> undefined
            end
    end.

live_root_price(Opts) ->
    {ok, Winston} =
        hb_ao:resolve(#{ <<"device">> => <<"arweave@2.9">> },
            #{ <<"path">> => <<"/price">>, <<"size">> => 0 }, Opts),
    MicroUSD = ar_usd_micro(Opts),
    Margin = nonneg_opt(gas_root_margin_bp, ?ROOT_MARGIN_BP, Opts),
    root_units(int(Winston), MicroUSD, Margin).

%% @doc `ceil(winston * AR_USD / 1e12 * 1e6 * (1 + margin))' PUSD units,
%% with AR/USD in millionths of a dollar and the margin in basis points.
root_units(Winston, MicroUSD, MarginBP) ->
    Den = 1000000000000 * ?BP,
    (Winston * MicroUSD * (?BP + MarginBP) + Den - 1) div Den.

%% AR/USD in millionths of a dollar, from `gas_root_usd_source' (a Coinbase
%% spot price by default: `{"data": {"amount": "6.12"}}').
ar_usd_micro(Opts) ->
    URL = hb_util:list(hb_opts:get(gas_root_usd_source, ?ROOT_USD_SOURCE, Opts)),
    _ = application:ensure_all_started([inets, ssl]),
    {ok, {{_, 200, _}, _, Body}} =
        httpc:request(get, {URL, []}, [{timeout, 10000}], [{body_format, binary}]),
    #{ <<"data">> := #{ <<"amount">> := Amount } } = hb_json:decode(Body),
    decimal_micro(hb_util:bin(Amount)).

%% A decimal string as an integer count of millionths, rounded down.
decimal_micro(Bin) ->
    case binary:split(string:trim(Bin), <<".">>) of
        [Whole] -> binary_to_integer(Whole) * 1000000;
        [Whole, Frac] ->
            F = binary:part(<<Frac/binary, "000000">>, 0, 6),
            binary_to_integer(Whole) * 1000000 + binary_to_integer(F)
    end.

%% Chains off, or no ledger: nothing. Never a crash on the computing or
%% delivering path.
safely(Opts, Fun) ->
    case mode(Opts) of
        off -> ok;
        _ ->
            case instance(Opts) of
                undefined -> ok;
                I ->
                    try Fun(I, ledger(Opts)), ok
                    catch Class:Reason:Stack ->
                        ?event(gas_ledger, {chain_crash, Class, Reason, {trace, Stack}}),
                        ok
                    end
            end
    end.

%% The node's ledger, started if nothing has started it yet. With chains on
%% the node runs one, and a slot computed, loaded or stamped before anything
%% else started it (the worker catching up at boot) would otherwise lose its
%% chain: its outbox became orphans that nobody pays, ended for good (public,
%% 2026-12-07 23:30: 200 Loan Wolf payouts at startup, `payer null').
%% The ledger is `gas-ledger@1.0''s: this library is packaged into every
%% device that computes or delivers, where `dev_gas_ledger' names no module,
%% so the device is found as the node loads it. It is started only with the
%% node's own options, never with these (a worker's): until the node's
%% options can be read (its server is not up yet, at boot) the caller waits
%% for them, as long as `?LEDGER_WAIT_MS', so a chain computed before the
%% ledger is up keeps its membership (public, 2026-12-07: 200 payouts ended
%% `exhausted', payer null, when it did not). Past that the node has no
%% server, and goes on without one.
instance(Opts) ->
    case lib_gas_ledger:running(Opts) of
        undefined ->
            case catch hb_device_load:reference(<<"gas-ledger@1.0">>, Opts) of
                {ok, Ledger} when is_atom(Ledger) ->
                    node_instance(Ledger, Opts,
                        erlang:monotonic_time(millisecond) + ?LEDGER_WAIT_MS);
                _ -> undefined
            end;
        I -> I
    end.

node_instance(Ledger, Opts, Deadline) ->
    case catch Ledger:node_instance(Opts) of
        I when is_map(I) -> I;
        _ ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(200), node_instance(Ledger, Opts, Deadline);
                false -> undefined
            end
    end.

%% @doc Settle the chains idle for `?IDLE_MS' (`idle/3'), release those
%% parked and untouched for `?MEMBER_MS', and remove the membership rows of
%% chains that are gone that the deliverer never finished, at most once per
%% `?SWEEP_MS' (the ledger owner's tick); and once per `?PRUNE_MS' the
%% estimates of `(process, Action)'s no longer used (`prune/3').
%%
%% Each kind of row is visited `?SWEEP_BATCH' at a time, from where the last
%% sweep stopped, and a sweep that stopped short runs again at the next tick:
%% every sweep finishes well inside the tick's deadline. One that read every
%% row at once was killed at the deadline on every tick on Paralith
%% (2026-12-10: 3.35M chains in flight), so nothing idle was ever parked or
%% released, and the rows only grew.
sweep(I, Opts) ->
    Due =
        mode(Opts) =/= off andalso
            (lib_gas_ledger:cache_get(I, chain_sweep_more) == {ok, true} orelse
                lib_gas_ledger:cache_insert_new(I, chain_sweep, true, ?SWEEP_MS)),
    case Due of
        true ->
            L = ledger(Opts),
            Now = now_ms(),
            Idle =
                visit(I, idle,
                    [{{{L, <<"cseen">>, '$1'}, '$2'}, [{'<', '$2', Now - ?IDLE_MS}], ['$1']}],
                    fun(CId) -> idle(I, L, CId) end),
            % A parked chain nothing has touched since for as long as its
            % membership rows are kept: what of it was in flight is lost.
            Lost =
                visit(I, lost,
                    [{{{L, <<"cpark">>, '$1'}, '$2'}, [{'<', '$2', Now - ?MEMBER_MS}], ['$1']}],
                    fun(CId) ->
                        lib_gas_ledger:get(I, {L, <<"cseen">>, CId}, undefined) == undefined
                            andalso release(I, L, CId, idle)
                    end),
            Stale =
                fun({Key, Member}) ->
                    stale_member(I, L, Key, Member, Now) andalso lib_gas_ledger:remove(I, Key)
                end,
            % One kind at a time: each reads only its own rows.
            Members =
                [visit(I, {member, T}, [{{{L, T, '_', '_'}, '_'}, [], ['$_']}], Stale)
                    || T <- ?MEMBERSHIP] ++
                [visit(I, {member, T}, [{{{L, T, '_', '_', '_'}, '_'}, [], ['$_']}], Stale)
                    || T <- [?SENT, ?ANSWERED, ?SENT_HOP, ?ANSWERED_HOP, ?REFUNDED_HOP,
                        ?DEPARTED]] ++
                [visit(I, {member, ?REFUND_FIXED},
                    [{{{L, ?REFUND_FIXED, '_'}, '_'}, [], ['$_']}], Stale)],
            More = lists:member(more, [Idle, Lost | Members]),
            lib_gas_ledger:cache_put(I, chain_sweep_more, More, ?SWEEP_CONT_MS),
            lib_gas_ledger:cache_insert_new(I, chain_prune, true, ?PRUNE_MS)
                andalso prune(I, L, Now),
            ok;
        false -> ok
    end.

%% Apply `Fun' to the next `?SWEEP_BATCH' rows `Spec' selects, from where the
%% last visit of `Kind' stopped: `more' if there are more, else `done'.
visit(I, Kind, Spec, Fun) ->
    Start =
        case lib_gas_ledger:cache_get(I, {chain_sweep, Kind}) of
            {ok, Cont} -> {continue, Cont};
            _ -> Spec
        end,
    {Rows, Next} = lib_gas_ledger:select(I, Start, ?SWEEP_BATCH),
    lists:foreach(Fun, Rows),
    case Next of
        done ->
            lib_gas_ledger:cache_delete(I, {chain_sweep, Kind}),
            done;
        Cont2 ->
            lib_gas_ledger:cache_put(I, {chain_sweep, Kind}, Cont2, ?SWEEP_CONT_MS),
            more
    end.

%% A membership row is kept while its chain is, and for `?MEMBER_MS' after;
%% a `cloaded' count goes with its slot's `cslot'.
stale_member(I, L, {_, <<"cloaded">>, P, Slot}, _Count, _Now) ->
    lib_gas_ledger:get(I, {L, <<"cslot">>, P, Slot}, undefined) == undefined;
stale_member(I, L, _Key, #{ <<"chain">> := CId, <<"at">> := At }, Now) ->
    lib_gas_ledger:get(I, {L, <<"chain">>, CId}, undefined) == undefined
        andalso At < Now - ?MEMBER_MS;
stale_member(_I, _L, _Key, _, _Now) -> true.

%%% In flight

touch(I, L, CId) -> lib_gas_ledger:put(I, {L, <<"cseen">>, CId}, now_ms()).

%% A chain idle for `?IDLE_MS'. With nothing of it in flight it is released.
%% With something in flight (a message assigned and not yet computed, an
%% entry not yet delivered) it is parked, never released: that message is
%% still the chain's, and is paid as the chain's whenever it moves. A push
%% computed more than ten minutes late found its chain released, and the
%% hops it sent were ended for good (`gas_chain_ended exhausted', 2026-12-07:
%% the PUSD L1<->L2 peer window froze). Parked, its hold goes back to its
%% payer, and what was left of the hold stays the most the chain may still
%% draw, from what the payer has then. Activity makes it idle-able again.
idle(I, L, CId) ->
    case lib_gas_ledger:get(I, {L, <<"cfly">>, CId}, undefined) of
        N when is_integer(N), N > 0 -> park(I, L, CId);
        _ ->
            release(I, L, CId, idle),
            % A chain already gone leaves its last activity behind.
            lib_gas_ledger:remove(I, {L, <<"cseen">>, CId})
    end.

park(I, L, CId) ->
    case lib_gas_ledger:get(I, {L, <<"chain">>, CId}, undefined) of
        Info = #{ <<"reserved">> := true, <<"account">> := Account } ->
            Left = lib_gas_ledger:get(I, {L, <<"cleft">>, CId}, 0),
            lib_gas_ledger:put(I, {L, <<"chain">>, CId}, Info#{ <<"reserved">> => false }),
            is_binary(Account) andalso is_integer(Left) andalso Left > 0
                andalso lib_gas_ledger:sub(I, {L, <<"held">>, Account}, Left),
            lib_gas_ledger:put(I, {L, <<"cpark">>, CId}, now_ms());
        #{} -> lib_gas_ledger:put(I, {L, <<"cpark">>, CId}, now_ms());
        _ -> ok
    end,
    lib_gas_ledger:remove(I, {L, <<"cseen">>, CId}).

%% @doc Change what of a chain is in flight; at nothing, release it.
fly(I, L, CId, Delta) ->
    case lib_gas_ledger:bump(I, {L, <<"cfly">>, CId}, Delta) of
        N when is_integer(N), N =< 0 -> release(I, L, CId, quiet);
        N when is_integer(N) -> touch(I, L, CId);
        undefined -> ok
    end.

%% @doc Release a chain once: what is left of its hold goes back to the
%% payer, the chain is recorded, and its rows are removed.
release(I, L, CId, Reason) ->
    case lib_gas_ledger:take_row(I, {L, <<"chain">>, CId}) of
        Info = #{ <<"account">> := Account, <<"reserved">> := Reserved } ->
            Take =
                fun(T) ->
                    case lib_gas_ledger:take_row(I, {L, T, CId}) of
                        V when is_integer(V) -> V;
                        _ -> 0
                    end
                end,
            Left = Take(<<"cleft">>),
            Drawn = Take(<<"cdrawn">>),
            Backed = Take(<<"cbacked">>),
            Over = Take(<<"cover">>),
            % In shadow, what the chain cost past where enforce would have ended it.
            Beyond = Take(<<"cbeyond">>),
            _ = Take(<<"cfly">>),
            _ = Take(<<"cseen">>),
            _ = Take(<<"cpark">>),
            _ = lib_gas_ledger:take_row(I, {L, <<"canswer">>, CId}),
            Fwd =
                [
                    {Loc, U}
                ||
                    {{_, _, _, Loc}, U} <-
                        lib_gas_ledger:select(I, [{{{L, <<"cfwd">>, CId, '_'}, '_'}, [], ['$_']}])
                ],
            [lib_gas_ledger:remove(I, {L, <<"cfwd">>, CId, Loc}) || {Loc, _} <- Fwd],
            case Reserved == true andalso is_binary(Account) andalso Left > 0 of
                true -> lib_gas_ledger:sub(I, {L, <<"held">>, Account}, Left);
                false -> ok
            end,
            record(I, L, CId, Info, Drawn, Backed, Over, Beyond, Fwd, Reason);
        _ -> ok
    end.

%% A released chain: one of the last `?RECENT' for `/chains', and a line of
%% its root's `(process, Action)' rollup and estimate. A chain whose root
%% this node never saw (`orphan') has neither.
record(I, L, CId, Info, Drawn, Backed, Over, Beyond, Fwd, Reason) ->
    #{ <<"process">> := P, <<"display">> := Display, <<"action">> := A, <<"estimate">> := Est,
        <<"limit">> := Limit, <<"ended">> := Ended, <<"payer">> := Payer } = Info,
    % The chain's whole cost: drawn (from its hold, and past it from its
    % payer), paid by backers, and (in shadow) what ran past where enforce
    % would have stopped it. The estimate learns from this, so a chain's
    % default hold grows to what it costs.
    Cost = Drawn + Backed + Beyond,
    N = lib_gas_ledger:add(I, {L, crecent_n}, 1),
    lib_gas_ledger:put(I, {L, crec, N rem ?RECENT},
        #{
            <<"chain">> => CId,
            <<"process">> => Display,
            <<"action">> => A,
            <<"payer">> => Payer,
            <<"estimate">> => Est,
            <<"held">> => Limit,
            <<"drawn">> => Drawn,
            <<"overrun">> => Over,
            <<"backed">> => Backed,
            <<"would-draw">> => Cost,
            <<"would-end-at">> => maps:get(<<"ended-at">>, Info, null),
            <<"forwarded">> => maps:from_list(Fwd),
            <<"ended">> => Ended,
            <<"released">> => atom_to_binary(Reason),
            <<"at">> => now_ms()
        }),
    case maps:get(<<"orphan">>, Info, false) of
        true -> ok;
        false ->
            Add = fun(F, V) -> lib_gas_ledger:add(I, {L, <<"acc">>, P, A, F}, V) end,
            Add(<<"chains">>, 1),
            Add(<<"drawn">>, Cost),
            Add(<<"overruns">>,
                case Backed > 0 orelse Over > 0 orelse Ended =/= null of true -> 1; false -> 0 end),
            Add(<<"overrun_units">>, Backed + Over),
            Add(<<"beyond">>, Beyond),
            Add(<<"ended">>, case Ended of null -> 0; _ -> 1 end),
            % Against the estimate in force when the chain began: what
            % `/chains' says is wrong.
            Add(<<"over_estimate">>, case Cost > Est of true -> 1; false -> 0 end),
            Add(<<"over_estimate_units">>, max(0, Cost - Est)),
            Cost > lib_gas_ledger:get(I, {L, <<"accmax">>, P, A}, 0)
                andalso lib_gas_ledger:put(I, {L, <<"accmax">>, P, A}, Cost),
            lib_gas_ledger:put(I, {L, <<"accname">>, P, A}, Display),
            % A spawn's cost is the spawn price: it is no measure of what a
            % write to the process costs, so it sets no default for one.
            update_estimate(I, L, P, A, sampler(Info), Cost, [Loc || {Loc, _} <- Fwd],
                maps:get(<<"class">>, Info, <<"write">>) =/= <<"spawn">>)
    end,
    metric(I, gas_chain_released_total, [Reason], 1).

%% Who a chain's cost is a sample of: its payer, one sample per window.
sampler(#{ <<"account">> := A }) when is_binary(A) -> A;
sampler(#{ <<"payer">> := P }) when is_binary(P) -> P;
sampler(_) -> <<>>.

%% @doc Learn what a chain of `(P, A)' costs. Each payer contributes one
%% sample per `?WINDOW_MS' (the most its chains cost in it), at most
%% `?SAMPLES' payers are kept (the oldest go), and a sample lasts
%% `?SAMPLE_MS'. The estimate is a high percentile of the samples, so one
%% payer's costly loop moves no one else's hold. The process's largest
%% estimate (`estmax') is the default for an `Action' of it never measured.
%% The nodes its chains forwarded to are kept with it.
update_estimate(I, L, P, A, Payer, Cost, Locs) ->
    update_estimate(I, L, P, A, Payer, Cost, Locs, true).

update_estimate(I, L, P, A, Payer, Cost, Locs, Default) ->
    Now = now_ms(),
    Key = {L, <<"estp">>, P, A},
    Live = live_samples(lib_gas_ledger:get(I, Key, #{}), Now),
    Sample =
        case maps:get(Payer, Live, undefined) of
            [Old, At] when At >= Now - ?WINDOW_MS -> [max(Old, Cost), At];
            _ -> [Cost, Now]
        end,
    Samples = newest(Live#{ Payer => Sample }, ?SAMPLES),
    lib_gas_ledger:put(I, Key, Samples),
    Est = percentile(Samples),
    Default andalso Est > decayed(lib_gas_ledger:get(I, {L, <<"estmax">>, P}, undefined), Now)
        andalso lib_gas_ledger:put(I, {L, <<"estmax">>, P}, {Est, Now}),
    case Locs of
        [] -> ok;
        _ ->
            Known = lib_gas_ledger:get(I, {L, <<"estnodes">>, P, A}, []),
            case lists:usort(Locs ++ Known) of
                Known -> ok;
                Merged -> lib_gas_ledger:put(I, {L, <<"estnodes">>, P, A}, Merged)
            end
    end.

%% @doc The estimate for `(P, A)': the percentile of its samples, or, for
%% one measured only before samples (an older build's row), that decayed;
%% `undefined' if it was never measured.
estimate(I, L, P, A) ->
    Now = now_ms(),
    case live_samples(lib_gas_ledger:get(I, {L, <<"estp">>, P, A}, #{}), Now) of
        Samples when map_size(Samples) > 0 -> percentile(Samples);
        _ ->
            case lib_gas_ledger:get(I, {L, <<"est">>, P, A}, undefined) of
                undefined -> undefined;
                Old -> decayed(Old, Now)
            end
    end.

live_samples(Samples, Now) when is_map(Samples) ->
    maps:filter(
        fun(_, [C, At]) -> is_integer(C) andalso is_integer(At) andalso At >= Now - ?SAMPLE_MS;
           (_, _) -> false
        end,
        Samples);
live_samples(_, _) -> #{}.

newest(Samples, N) when map_size(Samples) =< N -> Samples;
newest(Samples, N) ->
    Sorted = lists:sort(fun({_, [_, A]}, {_, [_, B]}) -> A >= B end, maps:to_list(Samples)),
    maps:from_list(lists:sublist(Sorted, N)).

%% The nearest-rank percentile of the samples' costs.
percentile(Samples) ->
    Costs = lists:sort([C || [C, _] <- maps:values(Samples)]),
    N = length(Costs),
    lists:nth(max(1, (?PERCENTILE * N + 99) div 100), Costs).

%% Forget the `(process, Action)'s whose estimate fell below one write:
%% their samples, rollup and nodes, and a process's largest estimate below
%% one write. An Action an attacker names once costs rows for a week, not
%% for ever.
prune(I, L, Now) ->
    Write =
        case lib_gas_ledger:desk_get(I, prices, undefined) of
            #{ classes := Classes } -> max(1, maps:get(<<"write">>, Classes, 1));
            _ -> 1
        end,
    Measured =
        lists:usort(
            lib_gas_ledger:select(I, [{{{L, <<"estp">>, '$1', '$2'}, '_'}, [], [{{'$1', '$2'}}]}])
                ++ lib_gas_ledger:select(I, [{{{L, <<"est">>, '$1', '$2'}, '_'}, [], [{{'$1', '$2'}}]}])),
    lists:foreach(
        fun({P, A}) ->
            case estimate(I, L, P, A) of
                E when is_integer(E), E >= Write -> ok;
                _ -> forget(I, L, P, A)
            end
        end,
        Measured),
    [
        lib_gas_ledger:remove(I, {L, <<"estmax">>, P})
    ||
        {P, M} <- lib_gas_ledger:select(I, [{{{L, <<"estmax">>, '$1'}, '$2'}, [], [{{'$1', '$2'}}]}]),
        decayed(M, Now) < Write
    ],
    ok.

forget(I, L, P, A) ->
    [lib_gas_ledger:remove(I, {L, T, P, A})
        || T <- [<<"estp">>, <<"est">>, <<"estnodes">>, <<"accmax">>, <<"accname">>]],
    [lib_gas_ledger:remove(I, {L, <<"acc">>, P, A, F})
        || F <- [<<"chains">>, <<"drawn">>, <<"overruns">>, <<"overrun_units">>, <<"beyond">>,
            <<"ended">>, <<"over_estimate">>, <<"over_estimate_units">>]],
    ok.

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

%%% Other nodes

%% @doc Stamp a push with the units its chain forwards to the node it leaves
%% for, before the deliverer signs it: `gas-forward', a key its signature
%% commits, so that the node it reaches holds exactly that for it, and this
%% node's departure draws exactly that (`dev_gas_ledger'). Whatever a process
%% wrote under that name is dropped first: only this node sets it. A push to a
%% process on this node (`Location' `undefined'), or with chains off, carries
%% none.
%%
%% An answer goes home: a push from a chain that another node's push started
%% (capped), back to the process that sent that push, forwards nothing and
%% names the slot it answers (`gas-origin'). That node pays it as a hop of the
%% chain that sent the push, from its payer (`dev_gas_ledger'), so the units
%% forwarded here never have to cover the way back. They were sized by what
%% chains cost on this node, and a Debit-Notice to the sender's node cost 20
%% writes against the few left (RNG node, 2026-12-09: Loan Wolf v4 payouts).
%%
%% An answer also returns what of the units forwarded its chain will not
%% draw (`gas-refund', `refund/3'), so the user pays what was used
%% (paralith-mono LEDGERS_V3.md, decision 5).
stamp(Msg, Target, Location, Opts) when is_map(Msg) ->
    Clean =
        maps:filter(
            fun(K, _) -> not (is_binary(K) andalso
                lists:member(norm(K),
                    [<<"gasforward">>, <<"gasorigin">>, <<"gasoriginkey">>, <<"gasrefund">>])) end,
            Msg),
    case Location == undefined orelse mode(Opts) == off orelse instance(Opts) of
        I when is_map(I) ->
            L = ledger(Opts),
            case {prices(I), answer(I, L, Clean, Target)} of
                {undefined, _} -> Clean;
                {_, {ok, Slot, Key, CId}} ->
                    Origin =
                        case Key of
                            null -> #{};
                            _ -> #{ ?ORIGIN_KEY => Key }
                        end,
                    % Written only where every node that verifies this one
                    % reads it (`gas_chain_refund', docs/FORMAT_CHANGES.md):
                    % an older follower compares it as part of the entry.
                    Refund =
                        case hb_opts:get(gas_chain_refund, false, Opts) == true
                                andalso refund(I, L, CId) of
                            R when is_integer(R), R > 0 -> #{ ?REFUND => integer_to_binary(R) };
                            _ -> #{}
                        end,
                    maps:merge(Clean#{ ?FORWARD => <<"0">>, ?ORIGIN => integer_to_binary(Slot) },
                        maps:merge(Origin, Refund));
                {Prices, no} ->
                    Class =
                        case maps:get(<<"type">>, Clean, undefined) of
                            <<"Process">> -> <<"spawn">>;
                            _ -> <<"write">>
                        end,
                    P = key(hb_util:bin(Target)),
                    Units = forward_units(I, peer_base(Location), P, action(Clean),
                        class_price(Prices, Class, P), Opts),
                    Clean#{ ?FORWARD => integer_to_binary(Units) }
            end;
        _ -> Clean
    end;
stamp(Msg, _Target, _Location, _Opts) -> Msg.

%% `{ok, Slot, Key}' when `Msg' (an outbox entry, with its `from-process',
%% `from-slot' and `from-outbox-key') is of a capped chain, goes to the
%% process whose push, entry `Key' of slot `Slot', started it (`Key' null for
%% a chain an earlier build started), and is that chain's answer: one
%% hop, one answer. The first such entry claims it (`canswer', taken again by
%% the same entry when it is signed again); any other goes as a push of the
%% chain like any other, on what is left of the units forwarded. Else `no'.
answer(I, L, Msg, Target) ->
    case {maps:get(<<"from-process">>, Msg, undefined), catch int(maps:get(<<"from-slot">>, Msg, undefined))} of
        {From, FromSlot} when is_binary(From), is_integer(FromSlot) ->
            case lib_gas_ledger:get(I, {L, <<"cslot">>, key(From), FromSlot}, undefined) of
                #{ <<"chain">> := CId, <<"capped">> := true, <<"origin">> := Origin,
                        <<"origin-slot">> := Slot } = Member
                        when is_binary(Origin), is_integer(Slot) ->
                    Entry = iolist_to_binary([key(From), ":", integer_to_binary(FromSlot), ":",
                        hb_util:bin(maps:get(<<"from-outbox-key">>, Msg, <<>>))]),
                    Claim = {L, <<"canswer">>, CId},
                    case key(Origin) == key(hb_util:bin(Target)) andalso
                            (lib_gas_ledger:insert_new(I, {Claim, Entry}) orelse
                                lib_gas_ledger:get(I, Claim, undefined) == Entry) of
                        true -> {ok, Slot, maps:get(<<"origin-key">>, Member, null), CId};
                        false -> no
                    end;
                _ -> no
            end;
        _ -> no
    end.

%% What an answer of chain `CId' returns of the units forwarded to it: what
%% is left of its hold when the answer is the only thing of the chain still
%% in flight, else nothing (what is left at release then stays with this
%% node's desk, as a quote paid in full). Fixed the first time the answer is
%% signed, so it is the same however often it is signed again. Only a chain
%% its sending node's clearing account paid returns anything: the units go
%% back to that account here (`clrused') as the sending node credits them
%% to the chain's payer there (`refunded/7').
refund(I, L, CId) ->
    Fixed = {L, ?REFUND_FIXED, CId},
    case lib_gas_ledger:get(I, Fixed, undefined) of
        #{ <<"units">> := Units } -> Units;
        _ ->
            Units =
                case {lib_gas_ledger:get(I, {L, <<"chain">>, CId}, undefined),
                        lib_gas_ledger:get(I, {L, <<"cfly">>, CId}, 0)} of
                    {#{ <<"clearing">> := true, <<"account">> := Acc }, Fly}
                            when is_binary(Acc), is_integer(Fly), Fly =< 1 ->
                        Left = lib_gas_ledger:get(I, {L, <<"cleft">>, CId}, 0),
                        case is_integer(Left) andalso Left > 0 andalso
                                lib_gas_ledger:take(I, {L, <<"cleft">>, CId}, Left, 0) of
                            true ->
                                lib_gas_ledger:sub(I, {L, <<"clrused">>, Acc}, Left),
                                lib_gas_ledger:add(I, {L, <<"clrrefund">>, Acc}, Left),
                                metric(I, gas_chain_units_total, [refunded], Left),
                                Left;
                            false -> 0
                        end;
                    _ -> 0
                end,
            lib_gas_ledger:put(I, Fixed,
                #{ <<"chain">> => CId, <<"units">> => Units, <<"at">> => now_ms() }),
            Units
    end.

%% @doc The units a hop to `Loc' takes with it: the peer's estimate for its
%% target (asked in the background), else the estimate for a process never
%% measured (`gas_chain_default_writes' writes, as the peer would hold it at
%% home). Nothing to a free node.
forward_units(_I, undefined, _P, _Action, Price, _Opts) -> Price;
forward_units(I, Loc, P, Action, Price, Opts) ->
    case peer_status(I, Loc, Opts) of
        free -> 0;
        _ ->
            Key = {peer_est, Loc, P, Action},
            % The last answer stands while a fresh one is asked for in the
            % background (at most once per `?PEER_RETRY_MS'): a chain that
            % crosses now and then is priced by what the peer last said,
            % not by the default every time its answer has aged.
            ask_peer(I, Key, fun() -> peer_estimate(Loc, P, Action, Opts) end),
            case lib_gas_ledger:cache_get(I, Key) of
                {ok, N} when is_integer(N), N > 0 -> max(Price, N);
                {ok, _} -> Price;
                not_found -> max(Price, Price * nonneg_opt(gas_chain_default_writes, 20, Opts))
            end
    end.

%% @doc The origin of a scheduler location (`scheme://host:port'), which
%% names a peer node; `undefined' for none.
peer_base(Location) when is_binary(Location) ->
    case catch uri_string:parse(Location) of
        #{ scheme := S, host := H } = U ->
            iolist_to_binary([S, "://", H,
                case maps:get(port, U, undefined) of
                    undefined -> <<>>;
                    Port -> [":", integer_to_binary(Port)]
                end]);
        _ -> undefined
    end;
peer_base(_) -> undefined.

%% @doc Whether a peer node takes this node's gas: `free' (no desk: nothing
%% to pay), `payable' (its desk takes a token of one of our families),
%% `unpayable' (its desk takes none). Asked of the peer in the background and
%% remembered for `?PEER_MS'; unknown counts as `payable'.
%%
%% A token's family is the token and the root its lane names (`token_root/3'):
%% every node's desk takes PUSD on a lane of its own, so no two nodes share a
%% token, but lanes of one root are one PUSD. A peer states the root of each
%% of its tokens in the table it serves (`with_roots/3'); a peer that states
%% none (a build before this) is judged on its tokens alone.
peer_status(_I, undefined, _Opts) -> payable;
peer_status(I, Loc, Opts) ->
    case lib_gas_ledger:cache_get(I, {peer, Loc}) of
        {ok, Status} -> Status;
        not_found ->
            ask_peer(I, {peer, Loc}, fun() -> probe_peer(I, Loc, Opts) end),
            payable
    end.

%% Ask a peer once per `?PEER_RETRY_MS' per question, off the scheduling
%% and delivering paths. An answer is kept for `?PEER_MS'.
ask_peer(I, Key, Ask) ->
    TTL =
        case Key of
            {peer_est, _, _, _} -> ?PEER_EST_MS;
            _ -> ?PEER_MS
        end,
    case lib_gas_ledger:cache_insert_new(I, {asking, Key}, true, min(TTL, ?PEER_RETRY_MS)) of
        false -> ok;
        true ->
            spawn(fun() ->
                case catch Ask() of
                    {ok, Answer} -> lib_gas_ledger:cache_put(I, Key, Answer, TTL);
                    {ok, Answer, Brief} -> lib_gas_ledger:cache_put(I, Key, Answer, min(TTL, Brief));
                    _ -> ok
                end
            end),
            ok
    end.

nonneg_opt(Key, Default, Opts) ->
    case catch int(hb_opts:get(Key, Default, Opts)) of
        N when is_integer(N), N >= 0 -> N;
        _ -> Default
    end.

probe_peer(I, Loc, Opts) ->
    case peer_json(Loc, <<"/~gas-ledger@1.0/prices">>, Opts) of
        {ok, #{ <<"prices">> := #{ <<"tokens">> := Tokens } }} when is_map(Tokens) ->
            Ours = families(I, Opts),
            case {verdict(Ours, Tokens), stated(I, Opts)} of
                % A verdict resting on a token of ours that showed no lane
                % info is kept only briefly: a lane still loading after a
                % restart shows none, and a node judged every peer unpayable
                % for ten minutes after each roll on that.
                {{ok, V}, false} -> {ok, V, ?PEER_RETRY_MS};
                {Res, _} -> Res
            end;
        {ok, _} -> {ok, free};
        absent -> {ok, free};
        error -> error
    end.

%% @doc A peer whose desk takes `Tokens' (its served table's), against our
%% families: `payable' if any of its tokens is of one of them.
verdict(unknown, _Tokens) -> error;
verdict(Ours, Tokens) ->
    Theirs = lists:append([family(T, stated_root(Info)) || {T, Info} <- maps:to_list(Tokens)]),
    case [F || F <- Theirs, lists:member(F, Ours)] of
        [] -> {ok, unpayable};
        _ -> {ok, payable}
    end.

%% Our desk's families, or `unknown' while the desk has no price table yet or
%% a token's state cannot be read here: no peer is judged on part of them.
families(I, Opts) ->
    IDs = desk_tokens(I),
    Roots = [token_root(I, ID, Opts) || ID <- IDs],
    case IDs == [] orelse lists:member(unknown, Roots) of
        true -> unknown;
        false -> lists:usort(lists:append(lists:zipwith(fun family/2, IDs, Roots)))
    end.

%% Whether every token of our desk had its root stated by its lane.
stated(I, Opts) ->
    lists:all(fun(ID) -> token_root(I, ID, Opts) =/= ID end, desk_tokens(I)).

desk_tokens(I) ->
    case prices(I) of
        #{ tokens := T } -> [ID || #{ id := ID } <- maps:values(T)];
        _ -> []
    end.

%% A token's family: the token, and the root its lane names.
family(T, Root) when is_binary(Root), Root =/= <<>> -> lists:usort([key(T), key(Root)]);
family(T, _) -> [key(T)].

stated_root(#{ <<"root">> := Root }) -> Root;
stated_root(_) -> undefined.

%% @doc The root a token's lane names (`laneinfo.root' in its published
%% state here), or the token itself for one that publishes no lane info (a
%% root, or a token with no lanes); `unknown' while its state cannot be read
%% here. A stated root is kept for `?PEER_MS'; "no lane info" only for
%% `?PEER_RETRY_MS', since a lane whose state is still loading shows none.
token_root(I, ID, Opts) ->
    case lib_gas_ledger:cache_get(I, {token_root, ID}) of
        {ok, Root} -> Root;
        not_found ->
            case catch lane_root(ID, Opts) of
                ID ->
                    lib_gas_ledger:cache_put(I, {token_root, ID}, ID, ?PEER_RETRY_MS),
                    ID;
                Root when is_binary(Root) ->
                    lib_gas_ledger:cache_put(I, {token_root, ID}, Root, ?PEER_MS),
                    Root;
                _ -> unknown
            end
    end.

lane_root(ID, Opts) ->
    NoHash = Opts#{ <<"hashpath">> => ignore },
    {ok, _, State} =
        case hb_process_view:held(ID) of
            {ok, _, _} = Held -> Held;
            not_found -> lib_process_cache:latest(ID, [], NoHash)
        end,
    Info =
        case hb_cache:ensure_all_loaded(hb_maps:get(<<"laneinfo">>, State, undefined, NoHash), NoHash) of
            B when is_binary(B) -> catch hb_json:decode(B);
            M when is_map(M) -> hb_cache:ensure_all_loaded(M, NoHash);
            _ -> #{}
        end,
    case Info of
        #{ <<"root">> := Root } when is_binary(Root), Root =/= <<>> -> Root;
        _ -> ID
    end.

%% @doc The desk's price table as this node serves it (`/prices'): each token
%% with the root its lane names, for a peer to find our families by.
with_roots(I, Raw = #{ <<"tokens">> := Tokens }, Opts) when is_map(Tokens) ->
    Raw#{
        <<"tokens">> =>
            maps:map(
                fun(ID, T) ->
                    case token_root(I, ID, Opts) of
                        Root when is_binary(Root), is_map(T) -> T#{ <<"root">> => Root };
                        _ -> T
                    end
                end,
                Tokens)
    };
with_roots(_I, Raw, _Opts) -> Raw.

%% The peer's estimate for a write of `Action' to `P': what such a chain costs
%% there, its own forwards included. The starter pays all of what is
%% forwarded, so it is the estimate, not the peer's (doubled) hold.
peer_estimate(Loc, P, Action, Opts) ->
    case peer_json(Loc, estimate_path(P, Action), Opts) of
        {ok, #{ <<"estimate">> := N }} when is_integer(N), N >= 0 -> {ok, N};
        _ -> error
    end.

%% The path of a peer's estimate for a process and action. Binary keys: given
%% string keys, `uri_string:compose_query/1' answers a string, which no binary
%% path can hold -- every ask crashed, and a forwarding node priced every
%% chain by the default (20 writes) for ever, however much its peer learned.
estimate_path(P, Action) ->
    Query = uri_string:compose_query([{<<"process">>, P}, {<<"action">>, Action}]),
    <<"/~gas-ledger@1.0/estimate?", Query/binary>>.

%% A peer's JSON answer: `{ok, Map}', `absent' for a 404, or `error' for
%% anything else -- a page that is not JSON at 200 included (the node's
%% landing page answers for a device it cannot reach), which is asked again
%% rather than taken for "no gas".
peer_json(Loc, Path, Opts) ->
    case catch hb_http:get(Loc, Path, Opts#{ <<"cache-control">> => [<<"no-store">>] }) of
        {ok, Res} when is_map(Res) ->
            case hb_maps:get(<<"body">>, Res, Res, Opts) of
                B when is_binary(B) ->
                    case catch hb_json:decode(B) of
                        M when is_map(M) -> {ok, M};
                        _ -> error
                    end;
                M when is_map(M) -> {ok, M};
                _ -> error
            end;
        {error, #{ <<"status">> := 404 }} -> absent;
        _ -> error
    end.

%% @doc A class's price for a process: `ceil(classes[class] * multiplier /
%% 10000)'.
class_price(Prices = #{ classes := Classes }, Class, Target) ->
    Base = maps:get(Class, Classes, 0),
    Multiplier = maps:get(Target, maps:get(processes, Prices), ?BP),
    (Base * Multiplier + ?BP - 1) div ?BP.

%% @doc The desk's price table the ledger holds, or `undefined'.
prices(I) -> lib_gas_ledger:desk_get(I, prices, undefined).

action(Msg) ->
    case [V || {K, V} <- maps:to_list(Msg), is_binary(K), norm(K) == <<"action">>] of
        [A] when is_binary(A) -> A;
        _ -> <<>>
    end.

norm(Name) -> string:lowercase(binary:replace(Name, [<<"-">>, <<"_">>], <<>>, [global])).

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
