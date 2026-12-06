%%% @doc `gas-ledger@1.0': a `p4@1.0' pricing device and ledger device in one,
%%% that prices requests from a gas desk's published price table and charges
%%% them to balances held in ETS and written behind to the node's store.
%%%
%%% The desk is a process on the node. Every two seconds the device reads its
%%% published `prices', accounts and `pool' keys from the local process cache
%%% and rebuilds its index. Accounts are the `accounts-<n>' buckets that
%%% `deskinfo.buckets' names, or a desk's single `accounts' key from before
%%% buckets. A balance is what the desk says was deposited, plus
%%% the first-deposit match, minus what this node has charged. A charge never
%%% sends a message. See `specs/gas-ledger@1.0.md'.
-module(dev_gas_ledger).
-specification("../../../specs/gas-ledger@1.0.md").
-device_libraries([lib_gas_chain, lib_gas_ledger, lib_meta, lib_process, lib_process_cache]).
-export([device_info/1]).
-export([estimate/3, price/3, balance/3, charge/3, topup/3, schedule/3]).
-export([account/3, pool/3, top/3, prices/3, chains/3]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%% Basis points in one times multiplier.
-define(BP, 10000).
%% How long a `needs-key' answer is remembered, in milliseconds: a missing
%% key briefly, a present one for longer.
-define(NEEDS_KEY_RETRY_MS, 10000).
-define(NEEDS_KEY_FOUND_MS, 600000).
%% How long a process's owner is remembered.
-define(OWNER_MS, 600000).
%% How long a charged assignment is remembered in memory: a local one until
%% the scheduler's index answers for it, one that left for another node for
%% as long as its deliverer may offer it again.
-define(ONCE_MS, 600000).
-define(ONCE_REMOTE_MS, 25 * 3600 * 1000).
%% The keys that name one emitted outbox message.
-define(ORIGIN_KEYS, [<<"from-process">>, <<"from-slot">>, <<"from-outbox-key">>]).
%% The most rows that `/top' returns, and how long its answer is reused.
-define(TOP_MAX, 500).
-define(TOP_CACHE_MS, 10000).
%% Chains (`GAS_CHAIN_BILLING.md', `lib_gas_chain'): how long a message's
%% chain is remembered until its slot is computed, and the most released
%% chains `/chains' lists.
-define(CHAIN_MS, 3600 * 1000).
-define(CHAIN_RECENT, 1000).
%% The chain model's shadow ledger. Every new durable row is keyed by binaries
%% (and this ledger tag is one): an older build reads the rows back with
%% binary_to_term(.., [safe]), which refuses an atom it has never seen, so an
%% atom here would stop a rolled-back node's ledger from starting.
-define(CHAIN_LEDGER, <<"chain">>).
%% How long another node's answer about its desk is used.
-define(PEER_MS, 600000).
%% The most `accounts-<n>' buckets a desk may name (it publishes 64).
-define(DESK_BUCKETS_MAX, 4096).
-define(PEER_RETRY_MS, 30000).

device_info(_) ->
    #{
        exports =>
            [
                <<"estimate">>, <<"price">>, <<"balance">>, <<"charge">>,
                <<"topup">>, <<"schedule">>, <<"account">>, <<"pool">>,
                <<"top">>, <<"prices">>, <<"chains">>
            ]
    }.

%%% p4 keys

%% @doc The price of a request before it runs, in PUSD units. In `shadow' the
%% estimate is 0, so p4 admits every request as it would without gas: shadow
%% only counts, at the response (`price', `charge') and at assignment.
estimate(_Base, Req, Opts) ->
    case {hb_maps:is_key(<<"request">>, Req, Opts), hb_maps:get(<<"process">>, Req, undefined, Opts)} of
        {false, Process} when is_binary(Process) -> chain_estimate(Process, Req, Opts);
        _ -> p4_estimate(Req, Opts)
    end.

p4_estimate(Req, Opts) ->
    case mode(Opts) of
        off -> {ok, 0};
        shadow -> {ok, 0};
        enforce ->
            I = instance(Opts),
            {Price, _Quote} = price_request(I, request_of(Req, Opts), Opts),
            {ok, Price}
    end.

%% @doc The price of a request after it ran. A request whose result is not a
%% success costs nothing.
price(_Base, Req, Opts) ->
    shadow_safe(Opts, {ok, 0}, fun() ->
        case mode(Opts) of
            off -> {ok, 0};
            _ ->
                case hb_maps:get(<<"status">>, Req, 200, Opts) of
                    Status when is_integer(Status), Status >= 200, Status < 300 ->
                        I = instance(Opts),
                        {Price, Quote} = price_request(I, request_of(Req, Opts), Opts),
                        count_special(I, Quote),
                        {ok, Price};
                    _ -> {ok, 0}
                end
        end
    end).

%% @doc In `shadow', a key never changes a response: a crash gives `Allow'
%% (and is counted), as if the device were not there.
shadow_safe(Opts, Allow, Fun) ->
    case mode(Opts) of
        shadow ->
            try Fun()
            catch Class:Reason:Stack ->
                ?event(gas_ledger, {shadow_crash, Class, Reason, {trace, Stack}}),
                catch metric(instance(Opts), inc, gas_hook_errors_total, []),
                Allow
            end;
        _ -> Fun()
    end.

%% @doc A balance. With a `target' (p4's admission check), whether the
%% request's payer can cover its price: `true' if a grant or the welcome grant
%% covers it, else the payer's own balance, which p4 compares with the price.
%% In `shadow' mode the check always passes. Without a `target', the signer's
%% own balance.
balance(_Base, Req, Opts) ->
    shadow_safe(Opts, {ok, true}, fun() -> do_balance(Req, Opts) end).

do_balance(Req, Opts) ->
    Request = request_of(Req, Opts),
    case {mode(Opts), hb_maps:is_key(<<"target">>, Req, Opts)} of
        {off, true} -> {ok, true};
        {Mode, IsAdmission} ->
            I = instance(Opts),
            L = ledger(Mode),
            {Price, Quote} = price_request(I, Request, Opts),
            Ctx = context(I, L, Quote, Request, Opts),
            case {IsAdmission, Ctx} of
                {false, #{ account := undefined }} -> {ok, 0};
                {false, _} -> {ok, own_balance(Ctx)};
                {true, _} when Price == 0 -> {ok, true};
                {true, #{ account := undefined }} ->
                    refused(I, Mode, unsigned),
                    admission(Mode, 0);
                {true, _} ->
                    case available(Ctx, Price) of
                        {ok, own} -> admission(Mode, own_balance(Ctx));
                        {ok, _Kind} -> {ok, true};
                        {refused, Reason} ->
                            refused(I, Mode, Reason),
                            admission(Mode, own_balance(Ctx))
                    end
            end
    end.

admission(shadow, _Balance) -> {ok, true};
admission(_, Balance) -> {ok, Balance}.

%% @doc Charge `quantity' PUSD units to the payer of `request'. Only the node
%% may charge: p4 calls this device as the kernel (`priv/hook-caller', which
%% no HTTP request can carry), or signs the charge with the node's key.
charge(_Base, RawReq, Opts) ->
    Start = erlang:monotonic_time(),
    IsKernel = hb_private:get(<<"hook-caller">>, RawReq, Opts) =:= <<"kernel">>,
    case IsKernel orelse lib_meta:authorized(hb_opts:committer(Opts), RawReq, Opts) of
        {error, not_authorized} ->
            {error, #{
                <<"status">> => 403,
                <<"body">> => <<"Charge not made by the node.">>
            }};
        Authorized ->
            Charge =
                case Authorized of
                    true -> RawReq;
                    {ok, Signed} -> Signed
                end,
            % The node made the charge. Its `request' keeps the keys the payer
            % did not sign (the path and method an ANS-104 item arrived with,
            % the client's IP), which the node gave it.
            Request = hb_maps:get(<<"request">>, RawReq, #{}, Opts#{ <<"hashpath">> => ignore }),
            Res =
                shadow_safe(Opts, {ok, true},
                    fun() -> do_charge(Charge#{ <<"request">> => Request }, Opts) end),
            metric(instance(Opts), observe, gas_charge_seconds, [],
                erlang:monotonic_time() - Start),
            Res
    end.

do_charge(Charge, Opts) ->
    Request = request_of(Charge, Opts),
    Quantity = int(hb_maps:get(<<"quantity">>, Charge, 0, Opts)),
    case {mode(Opts), Quantity} of
        {off, _} -> {ok, true};
        {_, 0} -> {ok, true};
        {_, Q} when Q < 0 ->
            {error, #{ <<"status">> => 400, <<"body">> => <<"Negative charge.">> }};
        {Mode, _} ->
            I = instance(Opts),
            {_Price, Quote} = price_request(I, Request, Opts),
            case {Mode, context(I, ledger(Mode), Quote, Request, Opts)} of
                {shadow, #{ account := undefined }} ->
                    refused(I, shadow, unsigned),
                    {ok, true};
                {enforce, #{ account := undefined }} ->
                    {error, #{ <<"status">> => 400, <<"body">> => <<"No single signer.">> }};
                {_, Ctx} ->
                    case {Mode, pay(Ctx, Quantity)} of
                        {_, {ok, _}} -> {ok, true};
                        {shadow, {refused, Reason}} ->
                            refused(I, shadow, Reason),
                            {ok, true};
                        {enforce, {refused, Reason}} ->
                            refused(I, enforce, Reason),
                            payment_required(Quantity, own_balance(Ctx))
                    end
            end
    end.

%% @doc p4's refusal, which clients read as "gas required".
payment_required(Price, Balance) ->
    {error, #{
        <<"status">> => 402,
        <<"body">> => <<"Insufficient funds">>,
        <<"price">> => Price,
        <<"balance">> => Balance
    }}.

%% @doc Credit an account, or the pool, outside the desk. Operator only; for
%% tests and emergencies. Credits both the real and the shadow ledger.
topup(_Base, Req, Opts) ->
    case lib_meta:is_authorized(<<"gas-topup">>, operator, Req, Opts) of
        {ok, Signed} ->
            I = instance(Opts),
            Amount = int(hb_maps:get(<<"amount">>, Signed, 0, Opts)),
            Prices = prices_of(I),
            Token =
                case hb_maps:get(<<"token">>, Signed, undefined, Opts) of
                    undefined -> first_token(Prices);
                    T -> key(T)
                end,
            case {Amount > 0, Token, hb_maps:get(<<"account">>, Signed, undefined, Opts)} of
                {false, _, _} -> bad_request(<<"amount">>);
                {_, undefined, _} -> bad_request(<<"token">>);
                {_, _, undefined} -> bad_request(<<"account">>);
                {true, Tok, <<"pool">>} ->
                    [lib_gas_ledger:add(I, {L, poolcredit, Tok}, Amount) || L <- [real, shadow]],
                    {ok, Amount};
                {true, Tok, Account} ->
                    Acc = key(Account),
                    [lib_gas_ledger:add(I, {L, credit, Acc, Tok}, Amount) || L <- [real, shadow]],
                    {ok, Amount}
            end;
        _ ->
            {error, #{ <<"status">> => 403, <<"body">> => <<"Top-up not made by the operator.">> }}
    end.

bad_request(Key) ->
    {error, #{ <<"status">> => 400, <<"body">> => <<"Bad ", Key/binary, ".">> }}.

%% @doc The `on/schedule' hook: every assignment this node makes is charged
%% here, once, before it is made, against the exact message and process the
%% scheduler assigns -- whatever path it came by (`http', `delivery',
%% `local'), spawns included -- and so is every outbox delivery that leaves
%% this node for another scheduler (`remote'). p4 never prices a write. A
%% `delivery' is charged to the owner of the sending process; anything else to
%% the single private-key signer of the message. Returns the hook request to
%% allow, or a 402 to refuse. A crash is counted and allows.
schedule(_Base, Req, Opts) ->
    case hb_private:get(<<"hook-caller">>, Req, Opts) of
        <<"kernel">> ->
            try schedule_hook(Req, Opts)
            catch Class:Reason:Stack ->
                ?event(gas_ledger, {schedule_hook_crash, Class, Reason, {trace, Stack}}),
                catch metric(instance(Opts), inc, gas_hook_errors_total, []),
                {ok, Req}
            end;
        _ -> {error, #{ <<"status">> => 401, <<"body">> => <<"Unauthorized caller.">> }}
    end.

schedule_hook(Req, Opts) ->
    Msg = hb_maps:get(<<"body">>, Req, #{}, Opts#{ <<"hashpath">> => ignore }),
    case {mode(Opts), is_map(Msg)} of
        {off, _} -> {ok, Req};
        {_, false} -> {ok, Req};
        {Mode, true} -> charge_assignment(instance(Opts), Mode, Req, Msg, Opts)
    end.

%% @doc Charge one assignment. `gas_chain_mode' says who pays
%% (`GAS_CHAIN_BILLING.md'): `off', the owner of a delivery's sending process
%% (`legacy_assignment/5'); `shadow', the same, while the chain model runs
%% beside it on its own ledger (`chain') and refuses nothing; `enforce', the
%% chain model alone, on the ledger of `gas_mode'.
charge_assignment(I, Mode, Req, Msg, Opts) ->
    case chain_mode(Opts) of
        off -> legacy_assignment(I, Mode, Req, Msg, Opts);
        shadow ->
            Res = legacy_assignment(I, Mode, Req, Msg, Opts),
            try chain_assignment(I, ?CHAIN_LEDGER, shadow, Req, Msg, Opts)
            catch Class:Reason:Stack ->
                ?event(gas_ledger, {chain_shadow_crash, Class, Reason, {trace, Stack}}),
                catch metric(I, inc, gas_hook_errors_total, [])
            end,
            Res;
        enforce -> chain_assignment(I, ledger(Mode), Mode, Req, Msg, Opts)
    end.

%% @doc Charge one assignment the way it was before chains. With no price
%% table yet, everything passes (fail-open, `gas_desk_refresh_age_seconds').
%% An exempt payer passes free. An assignment that nobody can be named for is
%% refused: nothing non-exempt is free because it has no single payer.
legacy_assignment(I, Mode, Req, Msg, Opts) ->
    L = ledger(Mode),
    Prices = prices_of(I),
    Source = hb_maps:get(<<"source">>, Req, <<"local">>, Opts),
    ProcID = hb_util:bin(hb_maps:get(<<"process">>, Req, <<>>, Opts)),
    Target = key(ProcID),
    Class =
        case hb_maps:get(<<"type">>, Msg, undefined, Opts) of
            <<"Process">> -> <<"spawn">>;
            _ -> <<"write">>
        end,
    Quote0 = #{ class => Class, target => Target, process => ProcID, msg => Msg },
    case {Prices, assignment_payer(I, Source, Req, Msg, Opts)} of
        {undefined, _} ->
            count_special(I, Quote0#{ special => no_prices }),
            {ok, Req};
        {_, exempt} ->
            count_special(I, Quote0#{ special => exempt }),
            {ok, Req};
        {_, undefined} ->
            case Mode of
                shadow ->
                    refused(I, shadow, unsigned),
                    {ok, Req};
                enforce ->
                    refused(I, enforce, unsigned),
                    payment_required(class_price(Prices, Class, Target), 0)
            end;
        {_, {Display, Account}} ->
            Ctx =
                (context(I, L, Quote0#{ special => none, payers => [] }, client_request(Req, Opts), Opts))#{
                    account => Account,
                    display => Display,
                    welcome => Source == <<"http">>
                },
            Sender =
                case Source of
                    <<"delivery">> -> hb_util:bin(hb_maps:get(<<"from-process">>, Req, <<>>, Opts));
                    _ -> Display
                end,
            Price = class_price(Prices, Class, Target),
            case Price > 0 andalso free_rule(Ctx, Sender, Price) of
                free ->
                    count_special(I, Quote0#{ special => free }),
                    {ok, Req};
                _ when Price == 0 -> {ok, Req};
                _ -> charge_once(Ctx, Mode, Req, Msg, Price, Opts)
            end
    end.

%% @doc Charge `Price' unless this assignment was charged already: a refused
%% or repeated message is offered again, and the scheduler refuses a message
%% it has assigned (409). In memory, an assignment is remembered for 10
%% minutes, after which the scheduler's own index of what it assigned
%% (`already_assigned/3', which survives a restart) answers; a delivery that
%% leaves for another node is remembered for 25 hours. A delivery is known by
%% where it came from (`from-process', `from-slot', `from-outbox-key'), so a
%% re-signed copy of it is the same delivery.
charge_once(Ctx = #{ i := I, l := L }, Mode, Req, Msg, Price, Opts) ->
    Source = hb_maps:get(<<"source">>, Req, <<"local">>, Opts),
    ProcID = hb_util:bin(hb_maps:get(<<"process">>, Req, <<>>, Opts)),
    Remote = hb_maps:get(<<"remote">>, Req, false, Opts) == true,
    Once = {once, L, key(ProcID), assignment_id(Source, Msg, Opts)},
    TTL =
        case Remote of
            true -> ?ONCE_REMOTE_MS;
            false -> ?ONCE_MS
        end,
    New =
        lib_gas_ledger:cache_insert_new(I, Once, true, TTL) andalso
            (Remote orelse not already_assigned(ProcID, Msg, Opts)),
    case New of
        false -> {ok, Req};
        true ->
            case {Mode, pay(Ctx, Price)} of
                {_, {ok, _}} -> {ok, Req};
                {shadow, {refused, Reason}} ->
                    refused(I, shadow, Reason),
                    {ok, Req};
                {enforce, {refused, Reason}} ->
                    lib_gas_ledger:cache_delete(I, Once),
                    refused(I, enforce, Reason),
                    payment_required(Price, own_balance(Ctx))
            end
    end.

%% @doc What makes two offers of a message the same assignment: a delivery's
%% origin, else the message's signed ID.
assignment_id(<<"delivery">>, Msg, Opts) ->
    Origin = [hb_maps:get(K, Msg, undefined, Opts) || K <- ?ORIGIN_KEYS],
    case lists:member(undefined, Origin) of
        false -> {origin, [hb_util:bin(V) || V <- Origin]};
        true -> hb_message:id(Msg, signed, Opts)
    end;
assignment_id(_, Msg, Opts) -> hb_message:id(Msg, signed, Opts).

%% @doc Who pays for an assignment: `exempt', `undefined' (nobody can be
%% named), or `{Display, Key}'. A delivery is paid by the owner of the
%% process that sent it (deliveries from an exempt sender are exempt,
%% `exempt_sender/3'); anything else by the private-key signer of the message
%% itself. A message signed by the node or an exempt signer is exempt.
assignment_payer(I, <<"delivery">>, Req, _Msg, Opts) ->
    case hb_maps:get(<<"from-process">>, Req, undefined, Opts) of
        undefined -> undefined;
        From ->
            case exempt_sender(I, From, Opts) of
                true -> exempt;
                false -> one_payer(owner_signers(I, hb_util:bin(From), Opts), Opts)
            end
    end;
assignment_payer(_I, Source, Req, Msg, Opts) ->
    ProcID = hb_maps:get(<<"process">>, Req, <<>>, Opts),
    Verified = hb_opts:get(verify_assignments, true, Opts) =/= false,
    case one_payer(authorisers(Msg, ProcID, Verified, Opts), Opts) of
        undefined when Source == <<"http">> ->
            case hb_private:get(<<"request">>, Req, undefined, Opts) of
                Outer when is_map(Outer) ->
                    one_payer(authorisers(Outer, ProcID, true, Opts), Opts);
                _ -> undefined
            end;
        Payer -> Payer
    end.

%% @doc The private-key signers of `Msg' whose own signature puts it on
%% `ProcID': it commits to a `target' that is the process, to a `path' that
%% begins with it, or to `type: Process' (a spawn, whose process ID is the
%% message's own). A charge is only ever made to someone who authorised the
%% message on THAT process: a signed message with no `target' can be put on
%% any process by anyone, and its signer did not choose which. A key that
%% another commitment covers (an HMAC anyone can add) names nothing. The
%% assigned message's signatures were verified by the scheduler (when
%% `Verified'), an HTTP request's by the node when it took it in; otherwise
%% they are verified here.
authorisers(Msg, ProcID, Verified, Opts) when is_map(Msg) ->
    Comms =
        case hb_maps:get(<<"commitments">>, Msg, #{}, Opts) of
            C when is_map(C) -> hb_cache:ensure_all_loaded(C, Opts);
            _ -> #{}
        end,
    BySigner =
        maps:groups_from_list(
            fun({_, C}) -> maps:get(<<"committer">>, C) end,
            fun({ID, _}) -> ID end,
            [
                {ID, C}
            ||
                {ID, C} <- maps:to_list(Comms),
                is_signature(C),
                is_binary(maps:get(<<"committer">>, C, undefined))
            ]
        ),
    Want = key(without_hint(hb_util:bin(ProcID))),
    [
        Signer
    ||
        {Signer, IDs} <- maps:to_list(BySigner),
        Verified orelse verifies(Msg, Signer, Opts),
        names_process(Msg, signed_keys(Msg, IDs, Opts), Want, Opts)
    ];
authorisers(_, _, _, _) -> [].

signed_keys(Msg, IDs, Opts) ->
    try hb_message:committed(Msg, IDs, Opts)
    catch _:_ -> []
    end.

names_process(Msg, Keys, Want, Opts) ->
    Value = fun(K) -> hb_maps:get(K, Msg, undefined, Opts) end,
    lists:any(
        fun(<<"target">>) ->
                is_binary(Value(<<"target">>)) andalso
                    key(without_hint(Value(<<"target">>))) == Want;
           (<<"type">>) -> Value(<<"type">>) == <<"Process">>;
           (<<"path">>) ->
                is_binary(Value(<<"path">>)) andalso
                    key(element(1, path_parts(Value(<<"path">>)))) == Want;
           (_) -> false
        end,
        Keys
    ).

without_hint(ID) -> hd(binary:split(ID, [<<"?">>, <<"&">>])).

one_payer(Signers, Opts) ->
    Keys = [key(hb_util:committer_address(S)) || S <- Signers],
    Node = node_key(Opts),
    case lists:any(fun(K) -> K == Node orelse is_exempt_signer(K, Opts) end, Keys) of
        true -> exempt;
        false ->
            case Signers of
                [Signer] ->
                    Display = hb_util:committer_address(Signer),
                    {Display, key(Display)};
                _ -> undefined
            end
    end.

%% @doc Whether a process's deliveries are free: it is in
%% `gas_exempt_processes', or a launchpad in `gas_exempt_spawners' has
%% registered it (`refresh_spawners/2'). `From' is the sending process the
%% node's own deliverer stamped (`dev_scheduler:schedule_source/2'), never a
%% tag. One ETS lookup per listed launchpad: nothing is loaded or computed on
%% the scheduling path.
exempt_sender(I, From, Opts) ->
    K = key(From),
    lists:member(K, [key(P) || P <- hb_opts:get(gas_exempt_processes, [], Opts)])
        orelse lists:any(
            fun(LP) -> lib_gas_ledger:get(I, {spawned, key(LP), K}, false) =:= true end,
            spawners(Opts)
        ).

spawners(Opts) -> [hb_util:bin(P) || P <- hb_opts:get(gas_exempt_spawners, [], Opts)].

%% @doc Index what each launchpad in `gas_exempt_spawners' has registered, as
%% this node computed the launchpad: its newest published state in the node's
%% in-memory view (`hb_process_view:held/1'). A launchpad lists a process only
%% after it has read that process's spawn message itself and found the
%% reference code, so the launchpad's own computed state is the evidence of
%% parentage, never a key of the spawn or of a delivery, which anyone can
%% write. Run on the owner's tick, never on `on/schedule'. A row, once
%% indexed, is durable (`durable/1'), so a restart keeps it while the view
%% has not seen the launchpad again; a launchpad the view has not seen adds
%% nothing.
refresh_spawners(I, Opts) ->
    lists:foreach(fun(LP) -> catch refresh_spawner(I, LP, Opts) end, spawners(Opts)).

refresh_spawner(I, LP, Opts) ->
    case hb_process_view:held(LP) of
        {ok, Slot, State} ->
            case lib_gas_ledger:cache_get(I, {spawner_slot, key(LP)}) of
                {ok, Slot} -> ok;
                _ ->
                    lists:foreach(
                        fun(Child) ->
                            Row = {spawned, key(LP), key(Child)},
                            lib_gas_ledger:get(I, Row, false) =:= true
                                orelse lib_gas_ledger:put(I, Row, true)
                        end,
                        registered(State, Opts)
                    ),
                    lib_gas_ledger:cache_put(I, {spawner_slot, key(LP)}, Slot, ?OWNER_MS)
            end;
        not_found -> ok
    end.

%% @doc The processes a launchpad's published registry lists: the `id' (and
%% a Rugless launch's `pair') of every row of its `daos-<n>' (Yap: a list of
%% rows) and `launches-<n>' (Rugless: rows by token) buckets.
registered(State, Opts) ->
    lists:usort(
        [
            ID
        ||
            K <- maps:keys(State),
            registry_key(K),
            Row <- registry_rows(published(K, State, Opts)),
            F <- [<<"id">>, <<"pair">>],
            ID <- [maps:get(F, Row, undefined)],
            is_process_id(ID)
        ]
    ).

registry_key(<<"daos-", N/binary>>) -> is_digits(N);
registry_key(<<"launches-", N/binary>>) -> is_digits(N);
registry_key(_) -> false.

is_digits(<<>>) -> false;
is_digits(N) -> lists:all(fun(C) -> C >= $0 andalso C =< $9 end, binary_to_list(N)).

registry_rows(L) when is_list(L) -> [R || R <- L, is_map(R)];
registry_rows(M) when is_map(M) -> [R || R <- maps:values(M), is_map(R)];
registry_rows(_) -> [].

is_process_id(<<ID:43/binary>>) ->
    lists:all(
        fun(C) -> (C >= $a andalso C =< $z) orelse (C >= $A andalso C =< $Z) orelse
            (C >= $0 andalso C =< $9) orelse C == $- orelse C == $_ end,
        binary_to_list(ID)
    );
is_process_id(_) -> false.

%% @doc The request the welcome grant reads the client IP from: the hook's
%% `priv/ip', which the scheduler sets for a message that came over HTTP.
client_request(Req, Opts) ->
    case hb_private:get(<<"ip">>, Req, undefined, Opts) of
        IP when is_binary(IP) -> hb_private:set(#{}, <<"ip">>, IP, Opts);
        _ -> #{}
    end.

%% @doc Whether the scheduler has already assigned the message on the target
%% process: it indexes each assigned message under its signature IDs in its
%% store (`dev_scheduler_cache:write_message_slot/4'). This is what makes a
%% repeated delivery free after a restart has emptied the in-memory record;
%% the scheduler will refuse it with 409. One exact read per first delivery.
already_assigned(ProcID, Msg, Opts) when is_binary(ProcID), ProcID =/= <<>> ->
    Store = hb_opts:get(scheduler_store, hb_opts:get(store, no_store, Opts), Opts),
    lists:any(
        fun(ID) ->
            Path =
                hb_path:to_binary([
                    <<"~scheduler@1.0">>, <<"message-slots">>, hb_util:human_id(ProcID), ID
                ]),
            case catch hb_store:read(Store, #{ <<"read">> => Path, <<"exact">> => true }, Opts) of
                {ok, _} -> true;
                _ -> false
            end
        end,
        signature_ids(Msg, Opts)
    );
already_assigned(_, _, _) -> false.

%% @doc The IDs of a message's signature commitments, as the scheduler keys
%% them (`dev_scheduler_cache:signature_ids/2').
signature_ids(Msg, Opts) ->
    Comms = hb_cache:ensure_all_loaded(hb_maps:get(<<"commitments">>, Msg, #{}, Opts), Opts),
    [hb_util:human_id(ID) || {ID, C} <- maps:to_list(Comms), is_map(C), is_map_key(<<"committer">>, C)].

node_key(Opts) ->
    case catch hb_opts:committer(Opts) of
        C when is_binary(C) -> key(C);
        _ -> undefined
    end.

%% @doc The signers of a process's definition, remembered for ten minutes.
owner_signers(I, ProcID, Opts) ->
    case lib_gas_ledger:cache_get(I, {owner, key(ProcID)}) of
        {ok, Signers} -> Signers;
        not_found ->
            Signers =
                try hb_cache:read(ProcID, Opts) of
                    {ok, Proc} -> signature_signers(hb_cache:ensure_all_loaded(Proc, Opts), Opts);
                    _ -> []
                catch _:_ -> []
                end,
            Signers =/= [] andalso
                lib_gas_ledger:cache_put(I, {owner, key(ProcID)}, Signers, ?OWNER_MS),
            Signers
    end.

%% @doc Whether a write matches a `free' rule (its target process, `Action'
%% and, if the rule names one, `Recipient'), and moves money: its `Quantity'
%% is at least the rule's `min-quantity' and at least what the write would
%% have cost, and the sender's balance published by the token covers it after
%% the free transfers this node let through in the last two minutes. Those
%% are counted against the balance so that one balance cannot be spent on
%% many free messages before the token has processed them. A tag spelled two
%% ways is ambiguous (`tag/3'), and matches no rule.
free_rule(#{ prices := #{ free := Rules } = Prices, quote := Quote, i := I, l := L, opts := Opts },
        Sender, Price) ->
    #{ class := Class, target := Target, process := Token, msg := Msg } = Quote,
    Action = tag(<<"action">>, Msg, Opts),
    Recipient = tag(<<"recipient">>, Msg, Opts),
    Matches =
        [
            Rule
        ||
            Rule = #{ process := P, action := A, recipient := R } <- Rules,
            Class == <<"write">>,
            is_binary(Action),
            Recipient =/= ambiguous,
            P =:= Target,
            A =:= Action,
            R =:= any orelse (is_binary(Recipient) andalso R =:= key(Recipient))
        ],
    case Matches of
        [] -> none;
        [#{ min := Min, balance_key := Template } | _] ->
            Quantity =
                case tag(<<"quantity">>, Msg, Opts) of
                    Q when is_binary(Q) -> nonneg(Q);
                    _ -> 0
                end,
            Needed = max(max(Min, 1), units(Prices, Target, Price)),
            case Quantity >= Needed andalso is_binary(Sender) andalso Sender =/= <<>> of
                false -> none;
                true ->
                    Balance = published_balance(Token, Template, Sender, Opts),
                    Minute = erlang:system_time(second) div 60,
                    Who = key(Sender),
                    Earlier = lib_gas_ledger:get(I, {L, freeq, Target, Who, Minute - 1}, 0),
                    case
                        lib_gas_ledger:add_upto(I, {L, freeq, Target, Who, Minute},
                            Quantity, Balance - Earlier)
                    of
                        true -> free;
                        false -> none
                    end
            end
    end;
free_rule(_, _, _) -> none.

%% @doc An account's balance as a token process publishes it, from the local
%% process cache: under the key `Template' names (`{address}' replaced), or
%% in its `balances-<n>' bucket, the layout PUSD and the lua-patch tokens
%% publish (`token_bucket/3'). Never a scheduled read. Anything that is not
%% an integer is 0.
published_balance(Token, Template, Account, Opts) ->
    try latest_state(Token, Opts) of
        {ok, _, State} when is_map(State) ->
            Accounts = lists:usort([Account, string:lowercase(Account)]),
            Keyed =
                [
                    nonneg(hb_cache:ensure_all_loaded(V, Opts))
                ||
                    A <- Accounts,
                    K <- [binary:replace(Template, <<"{address}">>, A, [global])],
                    (V = hb_maps:get(K, State, undefined, Opts)) =/= undefined
                ],
            Folded = [folded_balance(State, A, Opts) || A <- Accounts],
            lists:max([0 | Keyed ++ Folded]);
        _ -> 0
    catch _:_ -> 0
    end.

%% @doc A process's newest published state: the node's in-memory view
%% (`hb_process_view:held/1') first, which never waits. The process cache
%% only for a process the view has not seen since the node started: on the
%% scheduling path a cache read can ask the very worker whose scheduler is
%% running this hook, and wait out its timeout (60 s a free top-up, staged
%% on release/rc4s).
latest_state(ProcID, Opts) ->
    case hb_process_view:held(ProcID) of
        {ok, _, _} = Held -> Held;
        not_found -> lib_process_cache:latest(ProcID, [], Opts#{ <<"hashpath">> => ignore })
    end.

%% @doc `Account''s entry in the token's `balances-<n>' bucket, or 0.
folded_balance(State, Account, Opts) ->
    Key = <<"balances-", (integer_to_binary(token_bucket(State, Account, Opts)))/binary>>,
    case hb_maps:get(Key, State, undefined, Opts) of
        undefined -> 0;
        Bucket ->
            case published_map(hb_cache:ensure_all_loaded(Bucket, Opts)) of
                #{ Account := V } -> nonneg(V);
                _ -> 0
            end
    end.

%% @doc The bucket `Account' falls in (packages/sdk folded-keys.mjs): under
%% the linear-hash geometry the token publishes as `buckets', else the fixed
%% 256 (the sum of the address's first four characters).
token_bucket(State, Account, Opts) ->
    Geometry =
        case published_map(hb_cache:ensure_all_loaded(
                hb_maps:get(<<"buckets">>, State, undefined, Opts), Opts)) of
            #{ <<"balances-">> := G } when is_map(G) -> G;
            _ -> undefined
        end,
    case Geometry of
        #{ <<"n0">> := N0, <<"level">> := Level, <<"split">> := Split } ->
            M = nonneg(N0) bsl nonneg(Level),
            H = lists:foldl(fun(C, Acc) -> (Acc * 31 + C) rem 1000000007 end, 0, binary_to_list(Account)),
            case M > 0 of
                false -> 0;
                true ->
                    B = H rem M,
                    case B < nonneg(Split) of
                        true -> H rem (2 * M);
                        false -> B
                    end
            end;
        _ ->
            lists:sum(binary_to_list(binary:part(Account, 0, min(4, byte_size(Account))))) rem 256
    end.

%% @doc A published value as a map: a map as is, a JSON object decoded.
published_map(M) when is_map(M) -> M;
published_map(Bin) when is_binary(Bin) ->
    case catch hb_json:decode(Bin) of
        M when is_map(M) -> M;
        _ -> undefined
    end;
published_map(_) -> undefined.

%%% Chains (paralith-mono docs/plans/GAS_CHAIN_BILLING.md)
%%%
%%% A signed write reserves the gas for its whole chain: its `Gas-Limit', or
%%% else the estimate for its process and `Action', is held from what its
%%% signer can spend, and every message the chain causes on this node is paid
%%% from that hold. Past the hold, the process that sends a message pays,
%%% from the grants made to it; with none left the message is not assigned
%%% (in enforce, a 402 with `gas: exhausted', which the deliverer finishes as
%%% terminal). A message that leaves for another node takes a forward out of
%%% the hold, the other node's estimate for its target: that node bills this
%%% node's float there, as it would any wallet.
%%%
%%% Which chain a message belongs to, what of a chain is in flight, and its
%%% release, are `lib_gas_chain''s: the worker and the deliverer drive them
%%% too. Chain state is in memory: a restart releases every hold, and a later
%%% message of a chain begun before it is paid past the hold.

chain_mode(Opts) -> lib_gas_chain:mode(Opts).

chain_ledger(Opts) -> lib_gas_chain:ledger(Opts).

chain_assignment(I, L, Mode, Req, Msg, Opts) ->
    case prices_of(I) of
        undefined -> {ok, Req};
        Prices ->
            Source = hb_maps:get(<<"source">>, Req, <<"local">>, Opts),
            ProcID = hb_util:bin(hb_maps:get(<<"process">>, Req, <<>>, Opts)),
            Remote = hb_maps:get(<<"remote">>, Req, false, Opts) == true,
            Class =
                case hb_maps:get(<<"type">>, Msg, undefined, Opts) of
                    <<"Process">> -> <<"spawn">>;
                    _ -> <<"write">>
                end,
            C = #{
                i => I, l => L, mode => Mode, req => Req, msg => Msg, opts => Opts,
                source => Source, proc => ProcID, remote => Remote, class => Class,
                prices => Prices, price => class_price(Prices, Class, key(ProcID)),
                akey => chain_key(Source, Req, Msg, Opts),
                location => peer_base(hb_maps:get(<<"location">>, Req, undefined, Opts))
            },
            % A node known not to take our gas is refused before the once
            % check, so a retry of the same entry ends too.
            case Remote andalso peer_status(I, maps:get(location, C), Opts) == unpayable of
                true -> chain_end(C, undefined, 0, unpayable);
                false -> chain_once(C)
            end
    end.

chain_once(C = #{ i := I, l := L, req := Req, msg := Msg, opts := Opts, source := Source,
        proc := ProcID, remote := Remote, akey := AKey }) ->
    Once = {conce, L, key(ProcID), AKey},
    TTL =
        case Remote of
            true -> ?ONCE_REMOTE_MS;
            false -> ?ONCE_MS
        end,
    New =
        lib_gas_ledger:cache_insert_new(I, Once, true, TTL) andalso
            (Remote orelse L == ?CHAIN_LEDGER orelse not already_assigned(ProcID, Msg, Opts)),
    case New of
        false -> {ok, Req};
        true ->
            Res =
                case Source of
                    <<"delivery">> -> chain_hop(C);
                    _ -> chain_root(C)
                end,
            case Res of
                {error, _} -> lib_gas_ledger:cache_delete(I, Once);
                _ -> ok
            end,
            Res
    end.

%% @doc What names an assignment both at the hook and when its slot is
%% computed: a delivery's origin, else the message's signature IDs.
chain_key(<<"delivery">>, Req, Msg, Opts) ->
    lib_gas_chain:origin_key(
        hb_maps:get(<<"from-process">>, Req,
            hb_maps:get(<<"from-process">>, Msg, undefined, Opts), Opts),
        hb_maps:get(<<"from-slot">>, Msg, undefined, Opts),
        hb_maps:get(<<"from-outbox-key">>, Msg, undefined, Opts),
        Msg,
        Opts
    );
chain_key(_, _Req, Msg, Opts) -> lib_gas_chain:sig_key(Msg, Opts).

%% @doc A signed write: the root of a chain. Its signer reserves the chain's
%% limit, then pays for the write from it. Nobody is exempt: not the node's
%% own keys, not `gas_exempt_signers' (Tyler, 2026-12-05). A key the node or
%% its operators write with is funded like any wallet (paralith-mono
%% `infra/nodes` gas-fund). Scheduler keys sign assignments, which are never
%% charged; a push this node's deliverer signs is a hop of its chain here, and a
%% write by this node's key on the node it is pushed to.
chain_root(C = #{ i := I, l := L, req := Req, msg := Msg, opts := Opts, source := Source,
        proc := ProcID, price := Price, class := Class }) ->
    Action = action_of(Msg, Opts),
    Estimate = estimate_units(I, L, key(ProcID), Action, Price),
    case chain_payer(Source, Req, Msg, Opts) of
        undefined ->
            chain_refuse(C, unsigned, payment_body(Price, 0, #{}));
        {Display, Account} ->
            Ctx =
                (context(I, L,
                    #{ class => Class, target => key(ProcID), process => ProcID, msg => Msg,
                        special => none, payers => [] },
                    client_request(Req, Opts), Opts))#{
                    account => Account,
                    display => Display,
                    welcome => Source == <<"http">>
                },
            case Price > 0 andalso free_rule(Ctx, Display, Price) of
                free ->
                    % A top-up the price table makes free: free all the way,
                    % so a wallet with no gas can still pay in.
                    new_chain(C, free, 0, Price, Estimate, false),
                    {ok, Req};
                _ -> chain_reserve(C, Ctx, Display, Account, Action, Estimate)
            end
    end.

%% The single private-key signer that put the message on this process
%% (`authorisers/4', as `assignment_payer/5' finds it), with no exemption.
chain_payer(Source, Req, Msg, Opts) ->
    ProcID = hb_maps:get(<<"process">>, Req, <<>>, Opts),
    Verified = hb_opts:get(verify_assignments, true, Opts) =/= false,
    case single_payer(authorisers(Msg, ProcID, Verified, Opts)) of
        undefined when Source == <<"http">> ->
            case hb_private:get(<<"request">>, Req, undefined, Opts) of
                Outer when is_map(Outer) -> single_payer(authorisers(Outer, ProcID, true, Opts));
                _ -> undefined
            end;
        Payer -> Payer
    end.

single_payer([Signer]) ->
    Display = hb_util:committer_address(Signer),
    {Display, key(Display)};
single_payer(_) -> undefined.

chain_reserve(C = #{ i := I, l := L, req := Req, msg := Msg, opts := Opts, proc := ProcID,
        price := Price }, Ctx, Display, Account, Action, Estimate) ->
    Limit =
        max(Price,
            case gas_limit(Msg, Opts) of
                undefined -> Estimate;
                Asked -> Asked
            end),
    Unpayable = unpayable_nodes(I, L, key(ProcID), Action, Opts),
    Body =
        payment_body(Price, own_balance(Ctx), #{
            <<"held">> => lib_gas_ledger:get(I, {L, held, Account}, 0),
            <<"limit">> => Limit,
            <<"estimate">> => Estimate,
            <<"unpayable">> => Unpayable
        }),
    Reserved =
        Unpayable == [] andalso
            lib_gas_ledger:add_upto(I, {L, held, Account}, Limit, spendable(Ctx, Price)),
    Result =
        case {Unpayable, Reserved} of
            {[_ | _], _} ->
                chain_refuse(C, unpayable, Body#{ <<"body">> => <<"Unpayable node">> });
            {_, false} -> chain_refuse(C, no_funds, Body);
            {_, true} ->
                case pay(Ctx, Price) of
                    {ok, _} ->
                        lib_gas_ledger:sub(I, {L, held, Account}, Price),
                        ok;
                    {refused, Reason} ->
                        lib_gas_ledger:sub(I, {L, held, Account}, Limit),
                        chain_refuse(C, Reason, Body)
                end
        end,
    case Result of
        {error, _} -> Result;
        _ ->
            new_chain(C, {Display, Account}, Limit - Price, Price, Estimate,
                Result == ok andalso Reserved),
            {ok, Req}
    end.

%% @doc A message one of this node's processes sent: paid from its chain's
%% hold, else by the sender's backers, else the chain ends here.
chain_hop(C = #{ i := I, l := L, req := Req, msg := Msg, opts := Opts, remote := Remote,
        price := Price }) ->
    From = hb_maps:get(<<"from-process">>, Req, undefined, Opts),
    Parent =
        case {From, catch int(hb_maps:get(<<"from-slot">>, Msg, undefined, Opts))} of
            {F, S} when is_binary(F), is_integer(S) ->
                lib_gas_ledger:cache_get(I, {cslot, L, key(F), S});
            _ -> not_found
        end,
    Units =
        case Remote of
            true -> forward_units(C);
            false -> Price
        end,
    case Parent of
        {ok, CId} ->
            Outcome =
                case draw(C, CId, Units) of
                    over -> back(C, CId, From, Units);
                    _ -> ok
                end,
            finish_hop(C, CId, Units, Outcome);
        not_found ->
            % A chain this node does not know (begun before a restart, or
            % forgotten): no hold, so its sender's backers pay from here on.
            metric(I, inc, gas_chain_orphans_total, []),
            case back(C, undefined, From, Units) of
                ok when Remote -> finish_hop(C, undefined, Units, ok);
                ok -> finish_hop(C, new_chain(C, none, 0, 0, 0, false), Units, ok);
                ended -> finish_hop(C, undefined, Units, ended)
            end
    end.

finish_hop(C = #{ req := Req }, CId, Units, ok) ->
    hop_allowed(C, CId, Units),
    {ok, Req};
finish_hop(C, CId, Units, ended) -> chain_end(C, CId, Units, exhausted).

%% Draw `Units' from a chain's hold, paid by its payer: `paid', `free', or
%% `over' when the hold (or the payer's balance) does not cover it.
draw(_C, _CId, 0) -> paid;
draw(C = #{ i := I, l := L }, CId, Units) ->
    case lib_gas_ledger:get(I, {L, chain, CId}, undefined) of
        #{ payer := free } ->
            % Free, and counted: a free chain's cost is still its estimate.
            lib_gas_ledger:add(I, {L, cdrawn, CId}, Units),
            free;
        #{ payer := {Display, Account}, reserved := Reserved } ->
            case lib_gas_ledger:take(I, {L, cleft, CId}, Units, 0) of
                false -> over;
                true ->
                    case pay(payer_ctx(C, Display, Account), Units) of
                        {ok, _} ->
                            Reserved andalso lib_gas_ledger:sub(I, {L, held, Account}, Units),
                            lib_gas_ledger:add(I, {L, cdrawn, CId}, Units),
                            metric(I, inc, gas_chain_units_total, [drawn], Units),
                            paid;
                        {refused, _} ->
                            lib_gas_ledger:add(I, {L, cleft, CId}, Units),
                            over
                    end
            end;
        _ -> over
    end.

%% The context a chain's payer pays a hop in: it may spend a welcome grant
%% it already has, never be given one.
payer_ctx(#{ i := I, l := L, proc := ProcID, msg := Msg, opts := Opts }, Display, Account) ->
    (context(I, L,
        #{ class => <<"write">>, target => key(ProcID), process => ProcID, msg => Msg,
            special => none, payers => [] },
        #{}, Opts))#{ account => Account, display => Display, welcome => spend }.

%% Past the hold: the grants made to the sending process pay, or the chain
%% ends.
back(_C, _CId, _From, 0) -> ok;
back(#{ i := I, l := L, proc := ProcID, msg := Msg, opts := Opts }, CId, From, Units)
        when is_binary(From) ->
    Sender = key(From),
    Ctx =
        (context(I, L,
            #{ class => <<"write">>, target => key(ProcID), process => ProcID, msg => Msg,
                special => none, payers => [] },
            #{}, Opts))#{ account => Sender, display => From, welcome => false },
    case pay_grants(Ctx, Units) of
        {ok, grant, _T, U} ->
            CId =/= undefined andalso lib_gas_ledger:add(I, {L, cbacked, CId}, Units),
            lib_gas_ledger:add(I, {L, <<"backed_by">>, Sender}, Units),
            L =/= ?CHAIN_LEDGER andalso lib_gas_ledger:usage_add(I, hour(), Sender, From, U),
            metric(I, inc, gas_chain_units_total, [backed], Units),
            ok;
        _ -> ended
    end;
back(_, _, _, _) -> ended.

%% A hop that is allowed: one that left for another node is no longer in
%% flight here; one assigned here is the chain's when its slot is computed.
hop_allowed(_C, undefined, _Units) -> ok;
hop_allowed(#{ i := I, l := L, remote := true, location := Loc }, CId, Units) ->
    is_binary(Loc) andalso lib_gas_ledger:add(I, {L, cfwd, CId, Loc}, Units),
    metric(I, inc, gas_chain_units_total, [forwarded], Units),
    lib_gas_chain:fly(I, L, CId, -1);
hop_allowed(#{ i := I, l := L, proc := ProcID, akey := AKey }, CId, _Units) ->
    lib_gas_chain:touch(I, L, CId),
    lib_gas_ledger:cache_put(I, {cpend, L, key(ProcID), AKey}, CId, ?CHAIN_MS).

%% The chain ends at this message. In enforce it is not assigned: a 402
%% whose `gas' the deliverer reads as terminal. Otherwise (shadow) it goes on,
%% and what it and the rest of the chain cost past this point is counted
%% (`cbeyond'), so the readout and the estimate see the chain's whole cost and
%% where it would have stopped.
chain_end(C = #{ i := I, l := L, mode := Mode, req := Req, proc := ProcID }, CId, Units, Reason) ->
    metric(I, inc, gas_chain_ended_total, [Reason, Mode]),
    case CId of
        undefined -> ok;
        _ ->
            case lib_gas_ledger:get(I, {L, chain, CId}, undefined) of
                Info = #{ ended := false } ->
                    lib_gas_ledger:put(I, {L, chain, CId}, Info#{ ended := Reason, ended_at => ProcID });
                _ -> ok
            end,
            Mode =/= enforce andalso Units > 0 andalso lib_gas_ledger:add(I, {L, cbeyond, CId}, Units)
    end,
    case {Mode, CId} of
        {enforce, _} ->
            {error, #{
                <<"status">> => 402,
                <<"body">> =>
                    case Reason of
                        unpayable -> <<"The target's node does not take this node's gas.">>;
                        _ -> <<"Gas exhausted: the chain's reservation is spent and the sender has no backing.">>
                    end,
                <<"gas">> => atom_to_binary(Reason)
            }};
        {_, undefined} -> {ok, Req};
        _ ->
            hop_allowed(C, CId, 0),
            {ok, Req}
    end.

chain_refuse(#{ i := I, mode := Mode }, Reason, Body) ->
    metric(I, inc, gas_chain_refused_total, [Reason, Mode]),
    case Mode of
        enforce -> {error, Body};
        _ -> continue
    end.

%% @doc A 402's fields: what was asked, what the payer has, and the chain's.
payment_body(Price, Balance, Extra) ->
    maps:merge(
        #{
            <<"status">> => 402,
            <<"body">> => <<"Insufficient funds">>,
            <<"price">> => Price,
            <<"balance">> => Balance
        },
        Extra
    ).

new_chain(#{ i := I, l := L, proc := ProcID, msg := Msg, opts := Opts, akey := AKey,
        remote := Remote }, Payer, Left, Drawn, Estimate, Reserved) ->
    CId = erlang:unique_integer([positive, monotonic]),
    lib_gas_ledger:put(I, {L, chain, CId},
        #{
            payer => Payer,
            process => key(ProcID),
            display => ProcID,
            action => action_of(Msg, Opts),
            estimate => Estimate,
            limit => Left + Drawn,
            reserved => Reserved,
            orphan => Payer == none,
            started => now_ms(),
            ended => false
        }),
    lib_gas_ledger:put(I, {L, cleft, CId}, Left),
    lib_gas_ledger:put(I, {L, cdrawn, CId}, Drawn),
    lib_gas_ledger:put(I, {L, cfly, CId}, 1),
    lib_gas_chain:touch(I, L, CId),
    Remote orelse lib_gas_ledger:cache_put(I, {cpend, L, key(ProcID), AKey}, CId, ?CHAIN_MS),
    Drawn > 0 andalso metric(I, inc, gas_chain_units_total, [drawn], Drawn),
    CId.

%% @doc The estimate for a `(process, Action)': the most a chain of it cost,
%% halving each day since, and never less than one write. The nodes its
%% chains forwarded to are remembered with it.
estimate_units(I, L, P, A, Price) ->
    max(Price, lib_gas_chain:decayed(lib_gas_ledger:get(I, {L, <<"est">>, P, chain_action(A)}, undefined), now_ms())).

chain_action(undefined) -> <<>>;
chain_action(A) -> A.

action_of(Msg, Opts) ->
    case tag(<<"action">>, Msg, Opts) of
        A when is_binary(A) -> A;
        _ -> undefined
    end.

%% The limit the signer set, in PUSD units: a `Gas-Limit' tag of the signed
%% message, however its name is spelled.
gas_limit(Msg, Opts) ->
    case tag(<<"gas-limit">>, Msg, Opts) of
        V when is_binary(V) ->
            case nonneg(V) of
                0 -> undefined;
                N -> N
            end;
        _ -> undefined
    end.

%% @doc What a payer can hold, in PUSD units: its own balance, what the
%% grants made to it still cover, and its welcome writes (or the writes it
%% would be given).
spendable(Ctx = #{ i := I, l := L, account := Acc, prices := Prices }, Price) ->
    Welcome =
        case lib_gas_ledger:get(I, {L, welcome, Acc}, undefined) of
            Left when is_integer(Left) -> max(0, Left) * Price;
            undefined ->
                case welcome_available(Ctx, Price) of
                    {ok, welcome} -> maps:get(writes, maps:get(welcome, Prices), 0) * Price;
                    _ -> 0
                end
        end,
    own_balance(Ctx) + grant_room(Ctx) + Welcome.

grant_room(#{ i := I, l := L, account := Acc, prices := Prices }) ->
    Now = erlang:system_time(millisecond),
    lists:sum(
        [
            begin
                {Num, Den} = rate(Prices, T),
                Room =
                    min(
                        Limit - lib_gas_ledger:get(I, {L, gspent, G, Acc, T, Created}, 0),
                        credited(I, L, G, T) - lib_gas_ledger:get(I, {L, spent, G, T}, 0)
                    ),
                max(0, Room) * Den div Num
            end
        ||
            #{ granter := G, limit := Limit, expires := Expires, token := Tok, created := Created }
                <- lib_gas_ledger:desk_get(I, {grants, Acc}, []),
            Expires == 0 orelse Expires > Now,
            T <- lists:sublist(grant_tokens(Prices, Tok), 1)
        ]
    ).

%%% Chains: other nodes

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
%% to pay), `payable' (its desk takes one of our tokens), `unpayable' (its
%% desk takes none of them). Asked of the peer in the background and
%% remembered for `?PEER_MS'; unknown counts as `payable'.
peer_status(_I, undefined, _Opts) -> payable;
peer_status(I, Loc, Opts) ->
    case lib_gas_ledger:cache_get(I, {peer, Loc}) of
        {ok, Status} -> Status;
        not_found ->
            ask_peer(I, Loc, {peer, Loc}, fun() -> probe_peer(I, Loc, Opts) end),
            payable
    end.

%% @doc The units a hop to `Loc' takes with it: the peer's estimate for the
%% target (asked in the background), else one write. Nothing to a free node.
forward_units(#{ location := undefined, price := Price }) -> Price;
forward_units(#{ i := I, location := Loc, proc := ProcID, msg := Msg, opts := Opts,
        price := Price }) ->
    case peer_status(I, Loc, Opts) of
        free -> 0;
        _ ->
            Action = chain_action(action_of(Msg, Opts)),
            Key = {peer_est, Loc, key(ProcID), Action},
            case lib_gas_ledger:cache_get(I, Key) of
                {ok, N} when is_integer(N), N > 0 -> N;
                {ok, _} -> Price;
                not_found ->
                    ask_peer(I, Loc, Key,
                        fun() -> peer_estimate(Loc, ProcID, Action, Opts) end),
                    Price
            end
    end.

unpayable_nodes(I, L, P, A, Opts) ->
    [
        N
    ||
        N <- lib_gas_ledger:get(I, {L, <<"estnodes">>, P, chain_action(A)}, []),
        peer_status(I, N, Opts) == unpayable
    ].

%% Ask a peer once per `?PEER_RETRY_MS' per question, off the scheduling
%% path. An answer is kept for `?PEER_MS'; no answer is asked again.
ask_peer(I, _Loc, Key, Ask) ->
    case lib_gas_ledger:cache_insert_new(I, {asking, Key}, true, ?PEER_RETRY_MS) of
        false -> ok;
        true ->
            spawn(fun() ->
                case catch Ask() of
                    {ok, Answer} -> lib_gas_ledger:cache_put(I, Key, Answer, ?PEER_MS);
                    _ -> ok
                end
            end),
            ok
    end.

probe_peer(I, Loc, Opts) ->
    case peer_json(Loc, <<"/~gas-ledger@1.0/prices">>, Opts) of
        {ok, #{ <<"prices">> := #{ <<"tokens">> := Tokens } }} when is_map(Tokens) ->
            Ours = maps:keys(maps:get(tokens, prices_of(I), #{})),
            Theirs = [key(T) || T <- maps:keys(Tokens)],
            case [T || T <- Theirs, lists:member(T, Ours)] of
                [] -> {ok, unpayable};
                _ -> {ok, payable}
            end;
        {ok, #{ <<"prices">> := null }} -> {ok, free};
        {ok, _} -> {ok, free};
        absent -> {ok, free};
        error -> error
    end.

peer_estimate(Loc, ProcID, Action, Opts) ->
    Query = uri_string:compose_query([{"process", ProcID}, {"action", Action}]),
    case peer_json(Loc, <<"/~gas-ledger@1.0/estimate?", Query/binary>>, Opts) of
        {ok, #{ <<"estimate">> := N }} -> {ok, nonneg(N)};
        _ -> error
    end.

%% A peer's JSON answer: `{ok, Map}', `absent' for a 404 or a page that is
%% not JSON (the node's landing page answers a missing device at 200), or
%% `error'.
peer_json(Loc, Path, Opts) ->
    case catch hb_http:get(Loc, Path, Opts#{ <<"cache-control">> => [<<"no-store">>] }) of
        {ok, Res} when is_map(Res) ->
            Body = hb_maps:get(<<"body">>, Res, Res, Opts),
            case Body of
                B when is_binary(B) ->
                    case catch hb_json:decode(B) of
                        M when is_map(M) -> {ok, M};
                        _ -> absent
                    end;
                M when is_map(M) -> {ok, M};
                _ -> absent
            end;
        {error, #{ <<"status">> := 404 }} -> absent;
        _ -> error
    end.

%%% Read endpoints

%% @doc `GET /~gas-ledger@1.0/estimate?process=<pid>&action=<A>': what a write
%% of that `Action' to that process holds by default, and the nodes its
%% chains reach. Signs nothing.
chain_estimate(Process, Req, Opts) ->
    I = instance(Opts),
    L = chain_ledger(Opts),
    Action =
        case hb_maps:get(<<"action">>, Req, undefined, Opts) of
            A when is_binary(A) -> A;
            _ -> undefined
        end,
    Price =
        case prices_of(I) of
            undefined -> 0;
            Prices -> class_price(Prices, <<"write">>, key(Process))
        end,
    json(#{
        <<"process">> => Process,
        <<"action">> => chain_action(Action),
        <<"price">> => Price,
        <<"estimate">> => estimate_units(I, L, key(Process), Action, Price),
        <<"nodes">> => lib_gas_ledger:get(I, {L, <<"estnodes">>, key(Process), chain_action(Action)}, []),
        <<"unpayable">> => unpayable_nodes(I, L, key(Process), Action, Opts),
        <<"mode">> => atom_to_binary(chain_mode(Opts))
    }).

%% @doc `GET /~gas-ledger@1.0/chains?n=100': the accuracy readout. The last
%% released chains (newest first; `payer' or `process' filters them), and per
%% `(process, Action)': chains, their mean and largest cost, the estimate in
%% force, and how many ran past their hold or ended.
chains(_Base, Req, Opts) ->
    I = instance(Opts),
    L = chain_ledger(Opts),
    N = max(1, min(?CHAIN_RECENT, nonneg(hb_maps:get(<<"n">>, Req, 100, Opts)))),
    Filter =
        case {hb_maps:get(<<"payer">>, Req, undefined, Opts),
                hb_maps:get(<<"process">>, Req, undefined, Opts)} of
            {P, _} when is_binary(P) -> fun(S) -> key(maps:get(<<"payer">>, S)) == key(P) end;
            {_, P} when is_binary(P) -> fun(S) -> key(maps:get(<<"process">>, S)) == key(P) end;
            _ -> fun(_) -> true end
        end,
    json(#{
        <<"mode">> => atom_to_binary(chain_mode(Opts)),
        <<"in-flight">> =>
            length(lib_gas_ledger:select(I, [{{{L, chain, '_'}, '_'}, [], [true]}])),
        <<"recent">> => lists:sublist(lists:filter(Filter, lib_gas_chain:recent(I, L)), N),
        <<"by-action">> => rollup(I, L)
    }).

%% Most chains first.
rollup(I, L) ->
    Now = now_ms(),
    Keys = lib_gas_ledger:select(I, [{{{L, <<"acc">>, '$1', '$2', <<"chains">>}, '_'}, [], [{{'$1', '$2'}}]}]),
    Rows = [rollup_row(I, L, P, A, Now) || {P, A} <- Keys],
    lists:sort(fun(X, Y) -> maps:get(<<"chains">>, X) >= maps:get(<<"chains">>, Y) end, Rows).

rollup_row(I, L, P, A, Now) ->
    Get = fun(F) -> lib_gas_ledger:get(I, {L, <<"acc">>, P, A, F}, 0) end,
    Chains = Get(<<"chains">>),
    Est = lib_gas_chain:decayed(lib_gas_ledger:get(I, {L, <<"est">>, P, A}, undefined), Now),
    Max = lib_gas_ledger:get(I, {L, <<"accmax">>, P, A}, 0),
    #{
        <<"process">> => lib_gas_ledger:get(I, {L, <<"accname">>, P, A}, P),
        <<"action">> => A,
        <<"chains">> => Chains,
        <<"mean-drawn">> => Get(<<"drawn">>) div max(1, Chains),
        <<"max-drawn">> => Max,
        <<"estimate">> => Est,
        <<"over-estimate">> => Get(<<"over_estimate">>),
        <<"over-estimate-units">> => Get(<<"over_estimate_units">>),
        <<"overruns">> => Get(<<"overruns">>),
        <<"overrun-units">> => Get(<<"overrun_units">>),
        <<"beyond-units">> => Get(<<"beyond">>),
        <<"ended">> => Get(<<"ended">>)
    }.

%% @doc `GET /~gas-ledger@1.0/account?account=<addr>'.
account(_Base, Req, Opts) ->
    I = instance(Opts),
    Mode = mode(Opts),
    L = ledger(Mode),
    Raw = hb_util:bin(hb_maps:get(<<"account">>, Req, <<>>, Opts)),
    Acc = key(Raw),
    Prices = prices_of(I),
    Balances =
        maps:from_list(
            [
                {token_name(Prices, T), token_balance(I, L, Acc, T)}
            ||
                T <- tokens(Prices)
            ]
        ),
    Granted = lib_gas_ledger:get(I, {L, welcome_granted, Acc}, 0),
    Left = lib_gas_ledger:get(I, {L, welcome, Acc}, 0),
    Grants =
        [
            #{
                <<"granter">> => G,
                <<"limit">> => Limit,
                <<"spent">> =>
                    lists:sum(
                        [
                            lib_gas_ledger:get(I, {L, gspent, G, Acc, T, Created}, 0)
                        ||
                            T <- grant_tokens(Prices, Tok)
                        ]
                    ),
                <<"expires">> => Expires,
                <<"token">> => Tok,
                <<"created">> => Created
            }
        ||
            #{ granter := G, limit := Limit, expires := Expires, token := Tok,
                created := Created } <- lib_gas_ledger:desk_get(I, {grants, Acc}, [])
        ],
    {TodaySpent, TodayWrites} = today(I, Acc),
    json(#{
        <<"account">> => Raw,
        <<"balances">> => Balances,
        <<"welcome">> => #{ <<"granted">> => Granted, <<"left">> => Left },
        <<"grants-received">> => Grants,
        <<"today">> => #{ <<"writes">> => TodayWrites, <<"spent">> => TodaySpent },
        <<"mode">> => atom_to_binary(Mode),
        <<"prices-version">> => prices_version(Prices),
        <<"chain">> => account_chains(I, Acc, Opts)
    }).

%% An account's chains: what its chains in flight hold, what the grants made
%% to it (as a process) paid past other chains' holds, and its recent chains
%% that ended.
account_chains(I, Acc, Opts) ->
    L = chain_ledger(Opts),
    #{
        <<"mode">> => atom_to_binary(chain_mode(Opts)),
        <<"held">> => lib_gas_ledger:get(I, {L, held, Acc}, 0),
        <<"backed">> => lib_gas_ledger:get(I, {L, <<"backed_by">>, Acc}, 0),
        <<"ended">> =>
            [
                S
            ||
                S = #{ <<"ended">> := E, <<"payer">> := P } <- lib_gas_chain:recent(I, L),
                E =/= null,
                is_binary(P),
                key(P) == Acc
            ]
    }.

%% @doc `GET /~gas-ledger@1.0/pool'.
pool(_Base, _Req, Opts) ->
    I = instance(Opts),
    Mode = mode(Opts),
    L = ledger(Mode),
    Prices = prices_of(I),
    Day = day(),
    Hour = hour(),
    Pool =
        maps:from_list(
            [
                {
                    token_name(Prices, T),
                    #{
                        <<"deposited">> => pool_deposited(I, L, T),
                        <<"spent">> => lib_gas_ledger:get(I, {L, pool, T}, 0),
                        <<"balance">> => pool_balance(I, L, T)
                    }
                }
            ||
                T <- tokens(Prices)
            ]
        ),
    Burn =
        lists:sum(
            [
                lib_gas_ledger:get(I, {L, poolhour, H, T}, 0)
            ||
                T <- tokens(Prices),
                H <- lists:seq(Hour - 23, Hour)
            ]
        ),
    json(#{
        <<"node">> => hb_util:bin(hb_opts:get(gas_node_name, <<"node">>, Opts)),
        <<"pool">> => Pool,
        <<"welcome-issued">> =>
            #{
                <<"today">> => lib_gas_ledger:get(I, {L, issued, Day}, 0),
                <<"total">> => lib_gas_ledger:get(I, {L, issued_total}, 0)
            },
        <<"matched-total">> =>
            lists:sum([lib_gas_ledger:get(I, {L, matched_total, T}, 0) || T <- tokens(Prices)]),
        <<"burn-24h">> => Burn,
        <<"mode">> => atom_to_binary(Mode)
    }).

%% @doc `GET /~gas-ledger@1.0/top?n=50': the accounts that spent the most in
%% the last 24 hours.
top(_Base, Req, Opts) ->
    I = instance(Opts),
    L = ledger(mode(Opts)),
    N = max(1, min(?TOP_MAX, nonneg(hb_maps:get(<<"n">>, Req, 50, Opts)))),
    Prices = prices_of(I),
    json([
        #{
            <<"account">> => Display,
            <<"spent-24h">> => Spent,
            <<"writes-24h">> => Writes,
            <<"kind">> => account_kind(I, L, Prices, Acc)
        }
    ||
        {Acc, Spent, Writes, Display} <- lists:sublist(top_spenders(I), N)
    ]).

%% @doc The `?TOP_MAX' accounts that spent the most in the last 24 hours.
%% Walking the usage table is the one read that grows with the accounts, so
%% its answer is reused for `?TOP_CACHE_MS', one caller at a time walks it,
%% and the others are given the last answer.
top_spenders(I) ->
    Now = now_ms(),
    case lib_gas_ledger:cache_get(I, top) of
        {ok, {At, Top}} when Now - At < ?TOP_CACHE_MS -> Top;
        Cached ->
            case lib_gas_ledger:cache_insert_new(I, top_walk, true, 60000) of
                false ->
                    case Cached of
                        {ok, {_, Last}} -> Last;
                        _ -> []
                    end;
                true ->
                    Top =
                        try walk_top(I)
                        after lib_gas_ledger:cache_delete(I, top_walk)
                        end,
                    lib_gas_ledger:cache_put(I, top, {Now, Top}),
                    Top
            end
    end.

walk_top(#{ usage := Usage }) ->
    Since = hour() - 23,
    Totals =
        ets:foldl(
            fun({{H, Acc}, Spent, Writes, Display}, Acc0) when H >= Since, is_binary(Acc) ->
                    {S0, W0, _} = maps:get(Acc, Acc0, {0, 0, Display}),
                    Acc0#{ Acc => {S0 + Spent, W0 + Writes, Display} };
               (_, Acc0) -> Acc0
            end,
            #{},
            Usage
        ),
    lists:sublist(lists:reverse(lists:keysort(2,
        [{Acc, S, W, D} || {Acc, {S, W, D}} <- maps:to_list(Totals)])), ?TOP_MAX).

%% @doc `GET /~gas-ledger@1.0/prices': the table in force.
prices(_Base, _Req, Opts) ->
    I = instance(Opts),
    json(#{
        <<"prices">> => lib_gas_ledger:desk_get(I, prices_raw, null),
        <<"desk">> => lib_gas_ledger:desk_get(I, desk, null),
        <<"refreshed-at">> => lib_gas_ledger:desk_get(I, refreshed_at, null)
    }).

json(Term) ->
    {ok, #{
        <<"content-type">> => <<"application/json">>,
        <<"body">> => hb_json:encode(Term)
    }}.

account_kind(I, L, Prices, Acc) ->
    Deposited = lists:any(fun(T) -> token_balance_raw(I, L, Acc, T) > 0 end, tokens(Prices)),
    case {Deposited, lib_gas_ledger:get(I, {L, welcome_granted, Acc}, 0)} of
        {true, _} -> <<"own">>;
        {false, G} when G > 0 -> <<"welcome">>;
        _ -> <<"grant">>
    end.

%% @doc An account's spending and writes today: one lookup per hour of the
%% day, never a walk of the usage table.
today(#{ usage := Usage }, Acc) ->
    lists:foldl(
        fun(H, {S, W}) ->
            case ets:lookup(Usage, {H, Acc}) of
                [{_, Spent, Writes, _}] -> {S + Spent, W + Writes};
                [] -> {S, W}
            end
        end,
        {0, 0},
        lists:seq(day() * 24, hour())
    ).

%%% Pricing

%% @doc Price a request that p4 sees: `{Price, Quote}', where the quote holds
%% its class, target process, the message it schedules, its payers, and
%% whether it is exempt. A write costs nothing here: p4 prices reads only,
%% and every write is charged when it is assigned (`schedule/3'), against
%% the message the scheduler actually assigns. However a path is spelled, a
%% request is at worst priced as a read by p4 and charged as a write at
%% assignment.
price_request(I, Request, Opts) ->
    Prices = prices_of(I),
    Quote0 = classify(Request, Opts),
    case {Prices, Quote0} of
        {undefined, _} -> {0, Quote0#{ special => no_prices }};
        {_, #{ class := Class }} when Class == <<"write">>; Class == <<"spawn">> ->
            {0, Quote0#{ special => assignment }};
        _ ->
            case free_read(Prices, Request, Opts) of
                true -> {0, Quote0#{ special => free }};
                false -> price_read(Request, Prices, Quote0, Opts)
            end
    end.

price_read(Request, Prices, Quote0 = #{ class := Class, target := Target }, Opts) ->
    Payers = payers(Request, Opts),
    Quote = Quote0#{ payers => Payers },
    case one_payer(Payers, Opts) of
        exempt -> {0, Quote#{ special => exempt }};
        _ -> {class_price(Prices, Class, Target), Quote#{ special => none }}
    end.

%% @doc Whether a read is on the desk's `free-reads' list: the few feeds every
%% viewer of a site shares (a book, a catalog, the desk's prices), which cost
%% the node the same however many people watch them. Nothing else is free: a
%% read keeps its class price unless the table lists its path. Only a `GET':
%% a dry-run (a `POST' that runs without scheduling) is never free. A path is
%% compared without its query, segment by segment; a segment ending in `*'
%% matches any segment that starts with what comes before it.
free_read(#{ free_reads := Patterns }, Request, Opts) when Patterns =/= [] ->
    Method = string:uppercase(hb_util:bin(hb_maps:get(<<"method">>, Request, <<"GET">>, Opts))),
    Method =/= <<"POST">> andalso
        begin
            Segs = read_segments(hb_maps:get(<<"path">>, Request, <<"/">>, Opts)),
            lists:any(fun(P) -> segments_match(P, Segs) end, Patterns)
        end;
free_read(_, _, _) -> false.

read_segments(Path) when is_binary(Path) ->
    [NoQuery | _] = binary:split(Path, <<"?">>),
    [S || S <- binary:split(NoQuery, <<"/">>, [global]), S =/= <<>>];
read_segments(_) -> [].

segments_match([], []) -> true;
segments_match([X | P], [X | S]) -> segments_match(P, S);
segments_match([Pat | P], [Seg | S]) ->
    N = byte_size(Pat) - 1,
    N >= 0 andalso binary:last(Pat) == $* andalso
        binary:longest_common_prefix([Pat, Seg]) >= N andalso segments_match(P, S);
segments_match(_, _) -> false.

class_price(Prices = #{ classes := Classes }, Class, Target) ->
    Base = maps:get(Class, Classes, 0),
    Multiplier = maps:get(Target, maps:get(processes, Prices), ?BP),
    ceil_div(Base * Multiplier, ?BP).

%% @doc The class of a request, its target process and the message it
%% schedules. A write is a `POST' that schedules a message, to `schedule' or
%% to `push' (which schedules its body, then pushes); a spawn is a write of a
%% `Process'. Writes are not priced by p4 (`price_request/3'), so a path
%% spelling this misses is only priced as a read. A `GET .../push&slot=N'
%% schedules nothing: it waits for the node's own delivery of an outbox,
%% which the `on/schedule' hook charges to the sending process's owner, so it
%% is a read.
classify(Request, Opts) when is_map(Request) ->
    Method = string:uppercase(hb_util:bin(hb_maps:get(<<"method">>, Request, <<"GET">>, Opts))),
    {BaseID, Keys} = path_parts(hb_maps:get(<<"path">>, Request, <<"/">>, Opts)),
    IsWrite =
        Method == <<"POST">> andalso
            (lists:member(<<"schedule">>, Keys) orelse lists:member(<<"push">>, Keys)),
    Msg =
        case hb_maps:get(<<"body">>, Request, undefined, Opts#{ <<"hashpath">> => ignore }) of
            Body when is_map(Body) -> Body;
            _ -> Request
        end,
    Class =
        case IsWrite of
            true ->
                case hb_maps:get(<<"type">>, Msg, undefined, Opts) of
                    <<"Process">> -> <<"spawn">>;
                    _ -> <<"write">>
                end;
            false ->
                case signature_signers(Request, Opts) of
                    [] -> <<"read">>;
                    _ -> <<"read-signed">>
                end
        end,
    Target =
        case hb_maps:get(<<"target">>, Msg, undefined, Opts) of
            T when is_binary(T), T =/= <<>> -> key(T);
            _ -> key(BaseID)
        end,
    #{ class => Class, target => Target, msg => Msg };
classify(_, _) ->
    #{ class => <<"read">>, target => <<>>, msg => #{} }.

%% @doc The process ID at the head of a path, and the keys after it, without
%% their parameters or devices.
path_parts(Path) when is_binary(Path) ->
    [NoQuery | _] = binary:split(Path, <<"?">>),
    Segments = [S || S <- binary:split(NoQuery, <<"/">>, [global]), S =/= <<>>],
    Bare =
        fun(Seg) ->
            [K | _] = binary:split(Seg, [<<"&">>, <<"~">>, <<"+">>]),
            string:lowercase(K)
        end,
    case Segments of
        [] -> {<<>>, []};
        [First | Rest] ->
            [ID | _] = binary:split(First, [<<"~">>, <<"&">>]),
            BaseID =
                case byte_size(ID) of
                    43 -> ID;
                    _ -> <<>>
                end,
            {BaseID, [Bare(S) || S <- Rest]}
    end;
path_parts(_) -> {<<>>, []}.

is_exempt_signer(Account, Opts) ->
    lists:member(
        Account,
        [key(hb_util:committer_address(S)) || S <- hb_opts:get(gas_exempt_signers, [], Opts)]
    ).

count_special(I, #{ special := Special, class := Class }) when Special == exempt; Special == free ->
    metric(I, inc, gas_charges_total, [Class, Special]);
count_special(_, _) -> ok.

%%% Payers

%% @doc The signers of a request whose commitments are private-key signatures
%% that verify. An HMAC commitment never names a payer. p4 verifies them once
%% per request and hands them on in the request's `priv/p4-payers', which no
%% HTTP request can carry; without it they are verified here.
payers(Request, Opts) when is_map(Request) ->
    case hb_private:get(<<"p4-payers">>, Request, not_found, Opts) of
        Payers when is_list(Payers) -> Payers;
        _ ->
            case maps:get(<<"commitments">>, Request, undefined) of
                Comms when is_map(Comms), map_size(Comms) > 0 ->
                    Signed = only_signatures(Request),
                    [
                        S
                    ||
                        S <- hb_message:signers(Signed, Opts),
                        verifies(Signed, S, Opts)
                    ];
                _ -> []
            end
    end;
payers(_, _) -> [].

verifies(Msg, Signer, Opts) ->
    try hb_message:verify(Msg, [Signer], Opts) =:= true
    catch _:_ -> false
    end.

%% @doc The committers of a message's signature commitments, unverified: for
%% messages the node verified when it took them in.
signature_signers(Msg, Opts) when is_map(Msg) ->
    hb_message:signers(only_signatures(Msg), Opts);
signature_signers(_, _) -> [].

only_signatures(Msg) ->
    Comms =
        case maps:get(<<"commitments">>, Msg, #{}) of
            C when is_map(C) -> C;
            _ -> #{}
        end,
    Msg#{ <<"commitments">> => maps:filter(fun(_, C) -> is_signature(C) end, Comms) }.

%% @doc A commitment made with a private key. Its algorithm is read from
%% `type' or `alg'.
is_signature(C) when is_map(C) ->
    case maps:get(<<"type">>, C, maps:get(<<"alg">>, C, undefined)) of
        Alg when is_binary(Alg) -> is_signature_alg(string:lowercase(Alg));
        _ -> false
    end;
is_signature(_) -> false.

is_signature_alg(<<"rsa-pss-", _/binary>>) -> true;
is_signature_alg(<<"ecdsa-", _/binary>>) -> true;
is_signature_alg(<<"ed25519", _/binary>>) -> true;
is_signature_alg(<<"eddsa", _/binary>>) -> true;
is_signature_alg(<<"ethereum">>) -> true;
is_signature_alg(<<"typed_ethereum">>) -> true;
is_signature_alg(<<"solana">>) -> true;
is_signature_alg(_) -> false.

%%% Who pays

%% @doc The context of a charge: the ledger, prices, payer and request. The
%% payer is the quote's, or the request's if the quote did not need one.
context(I, L, Quote, Request, Opts) ->
    Payers =
        case maps:find(payers, Quote) of
            {ok, P} -> P;
            error -> payers(Request, Opts)
        end,
    {Display, Account} =
        case Payers of
            [Payer] ->
                D = hb_util:committer_address(Payer),
                {D, key(D)};
            _ -> {undefined, undefined}
        end,
    #{
        i => I,
        l => L,
        prices => prices_of(I),
        quote => Quote,
        account => Account,
        display => Display,
        request => Request,
        welcome => true,
        opts => Opts
    }.

%% @doc Charge `Price' PUSD units: the payer's own balance, then grants to the
%% payer, oldest first, then the welcome grant. Returns `{ok, Kind}' or
%% `{refused, Reason}'.
pay(#{ prices := undefined }, _Price) -> {ok, free};
pay(Ctx = #{ i := I, l := L, account := Acc, display := Display, quote := Quote }, Price) ->
    Steps = [fun pay_own/2, fun pay_grants/2, fun pay_welcome/2],
    case first(Steps, Ctx, Price, no_funds) of
        {ok, Kind, Token, Units} ->
            Class = maps:get(class, Quote, <<"write">>),
            % The chain model's shadow ledger (`chain') counts only its own
            % metrics: the usage and charge figures stay the model in force's.
            L =/= ?CHAIN_LEDGER andalso lib_gas_ledger:usage_add(I, hour(), Acc, Display, Units),
            case L of
                ?CHAIN_LEDGER -> ok;
                real ->
                    metric(I, inc, gas_charges_total, [Class, Kind]),
                    metric(I, inc, gas_charged_units_total, [token_metric(Ctx, Token), Kind], Units);
                shadow ->
                    metric(I, inc, gas_charges_total, [Class, Kind]),
                    metric(I, inc, gas_charged_units_total, [token_metric(Ctx, Token), Kind], Units),
                    metric(I, inc, gas_shadow_would_charge_units_total, [], Units)
            end,
            {ok, Kind};
        {refused, Reason} -> {refused, Reason}
    end.

first([], _Ctx, _Price, Reason) -> {refused, Reason};
first([Step | Rest], Ctx, Price, Reason0) ->
    case Step(Ctx, Price) of
        {ok, _, _, _} = Paid -> Paid;
        {refused, Reason} -> first(Rest, Ctx, Price, better_reason(Reason0, Reason));
        no -> first(Rest, Ctx, Price, Reason0)
    end.

%% A welcome refusal says more than "no funds".
better_reason(no_funds, Reason) -> Reason;
better_reason(Reason, _) -> Reason.

pay_own(#{ i := I, l := L, account := Acc, prices := Prices }, Price) ->
    first_token(
        fun(T) ->
            Units = units(Prices, T, Price),
            Limit = credited(I, L, Acc, T),
            case lib_gas_ledger:add_upto(I, {L, spent, Acc, T}, Units, Limit) of
                true -> {ok, own, T, Units};
                false -> no
            end
        end,
        tokens(Prices)
    ).

pay_grants(#{ i := I, l := L, account := Acc, prices := Prices }, Price) ->
    Now = erlang:system_time(millisecond),
    Grants = lib_gas_ledger:desk_get(I, {grants, Acc}, []),
    first_token(
        fun(#{ granter := G, limit := Limit, expires := Expires, token := Tok, created := Created }) ->
            case Expires == 0 orelse Expires > Now of
                false -> no;
                true ->
                    first_token(
                        fun(T) ->
                            Units = units(Prices, T, Price),
                            GKey = {L, gspent, G, Acc, T, Created},
                            case lib_gas_ledger:add_upto(I, GKey, Units, Limit) of
                                false -> no;
                                true ->
                                    case lib_gas_ledger:add_upto(I, {L, spent, G, T}, Units,
                                            credited(I, L, G, T)) of
                                        true -> {ok, grant, T, Units};
                                        false ->
                                            lib_gas_ledger:sub(I, GKey, Units),
                                            no
                                    end
                            end
                        end,
                        grant_tokens(Prices, Tok)
                    )
            end
        end,
        Grants
    ).

pay_welcome(#{ welcome := false }, _Price) -> no;
pay_welcome(#{ quote := #{ class := Class } }, _Price) when Class =/= <<"write">> -> no;
% A hop of a chain may spend the welcome writes its payer has, one per
% message of at most a write's price, and is never given any.
pay_welcome(Ctx = #{ welcome := spend, i := I, l := L, account := Acc, prices := Prices }, Price) ->
    Write = maps:get(<<"write">>, maps:get(classes, Prices), 0),
    case Price =< Write andalso lib_gas_ledger:get(I, {L, welcome, Acc}, undefined) of
        Left when is_integer(Left) -> spend_welcome(Ctx, {L, welcome, Acc}, Price);
        _ -> no
    end;
pay_welcome(Ctx = #{ i := I, l := L, account := Acc, prices := Prices }, Price) ->
    case maps:get(welcome, Prices) of
        #{ writes := Writes } when Writes > 0 ->
            Key = {L, welcome, Acc},
            case lib_gas_ledger:get(I, Key, undefined) of
                undefined ->
                    case issue_welcome(Ctx, Price) of
                        ok -> spend_welcome(Ctx, Key, Price);
                        Refused -> Refused
                    end;
                _ -> spend_welcome(Ctx, Key, Price)
            end;
        _ -> no
    end.

spend_welcome(#{ i := I, l := L, prices := Prices }, Key, Price) ->
    case lib_gas_ledger:take(I, Key, 1, 0) of
        false -> {refused, welcome_used};
        true ->
            case pool_pay(I, L, Prices, Price) of
                {ok, T, Units} -> {ok, welcome, T, Units};
                no ->
                    lib_gas_ledger:add(I, Key, 1),
                    {refused, pool_empty}
            end
    end.

%% @doc Pay `Price' from the pool, in the first token that covers it.
pool_pay(I, L, Prices, Price) ->
    first_token(
        fun(T) ->
            Units = units(Prices, T, Price),
            case lib_gas_ledger:add_upto(I, {L, pool, T}, Units, pool_deposited(I, L, T)) of
                true ->
                    lib_gas_ledger:add(I, {L, poolhour, hour(), T}, Units),
                    {ok, T, Units};
                false -> no
            end
        end,
        tokens(Prices)
    ).

%% @doc Give the welcome grant to a wallet the node has never seen, if it has
%% the `needs-key', its IP is under its limits and the pool has funds.
issue_welcome(Ctx = #{ i := I, l := L, account := Acc, prices := Prices }, Price) ->
    #{ welcome := W = #{ writes := Writes } } = Prices,
    maybe
        false ?= seen(Ctx) andalso {refused, welcome_used},
        true ?= has_needed_key(Ctx, W) orelse {refused, needs_key},
        true ?= pool_has(I, L, Prices, Price) orelse {refused, pool_empty},
        {ok, Undo} ?= reserve_ip(Ctx, W),
        true ?= lib_gas_ledger:insert_new(I, {{L, welcome, Acc}, Writes})
            orelse begin Undo(), ok end,
        lib_gas_ledger:put(I, {L, welcome_granted, Acc}, Writes),
        lib_gas_ledger:add(I, {L, issued, day()}, 1),
        lib_gas_ledger:add(I, {L, issued_total}, 1),
        L =/= ?CHAIN_LEDGER andalso metric(I, inc, gas_welcome_issued_total, []),
        ok
    end.

seen(#{ i := I, l := L, account := Acc, prices := Prices }) ->
    lists:any(
        fun(T) ->
            lib_gas_ledger:desk_get(I, {dep, Acc, T}, 0) > 0 orelse
                lib_gas_ledger:get(I, {L, spent, Acc, T}, 0) > 0
        end,
        tokens(Prices)
    ).

pool_has(I, L, Prices, Price) ->
    lists:any(
        fun(T) -> pool_balance(I, L, T) >= units(Prices, T, Price) end,
        tokens(Prices)
    ).

%% @doc Count a new wallet against its IP's daily limit, its IPv6 /48's, and
%% the node's hourly limit. Returns a function that undoes the counts.
reserve_ip(#{ i := I, l := L, request := Request, opts := Opts }, W) ->
    case client_ip(Request, Opts) of
        undefined -> {refused, no_ip};
        IP ->
            Day = day(),
            Limits =
                [{{L, ipday, IP, Day}, maps:get(per_ip_day, W), ip_limit}] ++
                case v6_prefix(IP) of
                    undefined -> [];
                    Prefix -> [{{L, v6day, Prefix, Day}, maps:get(per_v6_48_day, W), ip_limit}]
                end ++
                [{{L, nodehour, hour()}, maps:get(per_node_hour, W), node_limit}],
            reserve_all(I, Limits, [])
    end.

reserve_all(I, [], Done) ->
    {ok, fun() -> [lib_gas_ledger:sub(I, K, 1) || K <- Done], ok end};
reserve_all(I, [{Key, Limit, Reason} | Rest], Done) ->
    case lib_gas_ledger:add_upto(I, Key, 1, Limit) of
        true -> reserve_all(I, Rest, [Key | Done]);
        false ->
            [lib_gas_ledger:sub(I, K, 1) || K <- Done],
            {refused, Reason}
    end.

client_ip(Request, Opts) when is_map(Request) ->
    case hb_private:get(<<"ip">>, Request, undefined, Opts) of
        IP when is_binary(IP), IP =/= <<>> -> IP;
        _ -> undefined
    end;
client_ip(_, _) -> undefined.

v6_prefix(IP) ->
    case inet:parse_address(binary_to_list(IP)) of
        {ok, {A, B, C, _, _, _, _, _}} -> <<A:16, B:16, C:16>>;
        _ -> undefined
    end.

%% @doc Whether the `needs-key' of the welcome grant is published for the
%% wallet, if there is one, by any of its processes: a sharded game keeps each
%% account on exactly one shard, so the key is on one of them.
has_needed_key(_Ctx, #{ needs_key := undefined }) -> true;
has_needed_key(Ctx = #{ quote := Quote }, #{ needs_key := {Processes, IDs, Template, Actions} }) ->
    % The write that creates the key (a `Join') may not need it.
    case Quote of
        #{ class := <<"write">>, target := Target, msg := Msg } when Actions =/= [] ->
            (lists:member(Target, Processes)
                andalso lists:member(tag(<<"action">>, Msg, #{}), Actions))
                orelse key_published(Ctx, IDs, Template);
        _ -> key_published(Ctx, IDs, Template)
    end.

key_published(#{ i := I, account := Acc, display := Display, opts := Opts }, IDs, Template) ->
    case lib_gas_ledger:cache_get(I, {needs_key, Acc}) of
        {ok, Found} -> Found;
        not_found ->
            Key = binary:replace(Template, <<"{address}">>, Display, [global]),
            Keys = lists:usort([Key, string:lowercase(Key)]),
            Found =
                lists:any(
                    fun(Process) ->
                        try latest_state(Process, Opts) of
                            {ok, _, State} when is_map(State) ->
                                lists:any(fun(K) -> maps:is_key(K, State) end, Keys);
                            _ -> false
                        catch _:_ -> false
                        end
                    end,
                    IDs
                ),
            lib_gas_ledger:cache_put(I, {needs_key, Acc}, Found,
                case Found of
                    true -> ?NEEDS_KEY_FOUND_MS;
                    false -> ?NEEDS_KEY_RETRY_MS
                end),
            Found
    end.

%% @doc Whether `pay/2' would pay `Price', without paying it.
available(Ctx = #{ i := I, l := L, account := Acc, prices := Prices }, Price) ->
    Own =
        lists:any(
            fun(T) ->
                credited(I, L, Acc, T) - lib_gas_ledger:get(I, {L, spent, Acc, T}, 0)
                    >= units(Prices, T, Price)
            end,
            tokens(Prices)
        ),
    case Own orelse grant_available(Ctx, Price) of
        true when Own -> {ok, own};
        true -> {ok, grant};
        false -> welcome_available(Ctx, Price)
    end.

grant_available(#{ i := I, l := L, account := Acc, prices := Prices }, Price) ->
    Now = erlang:system_time(millisecond),
    lists:any(
        fun(#{ granter := G, limit := Limit, expires := Expires, token := Tok, created := Created }) ->
            (Expires == 0 orelse Expires > Now) andalso
                lists:any(
                    fun(T) ->
                        Units = units(Prices, T, Price),
                        lib_gas_ledger:get(I, {L, gspent, G, Acc, T, Created}, 0) + Units =< Limit
                            andalso credited(I, L, G, T) - lib_gas_ledger:get(I, {L, spent, G, T}, 0)
                                >= Units
                    end,
                    grant_tokens(Prices, Tok)
                )
        end,
        lib_gas_ledger:desk_get(I, {grants, Acc}, [])
    ).

welcome_available(#{ quote := #{ class := Class } }, _Price) when Class =/= <<"write">> ->
    {refused, no_funds};
welcome_available(Ctx = #{ i := I, l := L, account := Acc, prices := Prices }, Price) ->
    case maps:get(welcome, Prices) of
        W = #{ writes := Writes } when Writes > 0 ->
            case lib_gas_ledger:get(I, {L, welcome, Acc}, undefined) of
                Left when is_integer(Left), Left > 0 ->
                    case pool_has(I, L, Prices, Price) of
                        true -> {ok, welcome};
                        false -> {refused, pool_empty}
                    end;
                Left when is_integer(Left) -> {refused, welcome_used};
                undefined ->
                    maybe
                        false ?= seen(Ctx) andalso {refused, welcome_used},
                        true ?= has_needed_key(Ctx, W) orelse {refused, needs_key},
                        true ?= pool_has(I, L, Prices, Price) orelse {refused, pool_empty},
                        true ?= ip_room(Ctx, W),
                        {ok, welcome}
                    end
            end;
        _ -> {refused, no_funds}
    end.

ip_room(#{ i := I, l := L, request := Request, opts := Opts }, W) ->
    case client_ip(Request, Opts) of
        undefined -> {refused, no_ip};
        IP ->
            Day = day(),
            Under = fun(Key, Limit) -> lib_gas_ledger:get(I, Key, 0) < Limit end,
            V6 =
                case v6_prefix(IP) of
                    undefined -> true;
                    Prefix -> Under({L, v6day, Prefix, Day}, maps:get(per_v6_48_day, W))
                end,
            case
                {
                    Under({L, ipday, IP, Day}, maps:get(per_ip_day, W)) andalso V6,
                    Under({L, nodehour, hour()}, maps:get(per_node_hour, W))
                }
            of
                {true, true} -> true;
                {false, _} -> {refused, ip_limit};
                {_, false} -> {refused, node_limit}
            end
    end.

%%% Balances

%% @doc What an account may spend in a token: its deposits, its first-deposit
%% match and any operator top-up.
credited(I, L, Acc, T) ->
    lib_gas_ledger:desk_get(I, {dep, Acc, T}, 0)
        + lib_gas_ledger:get(I, {L, matched, Acc, T}, 0)
        + lib_gas_ledger:get(I, {L, credit, Acc, T}, 0).

token_balance_raw(I, L, Acc, T) ->
    credited(I, L, Acc, T) - lib_gas_ledger:get(I, {L, spent, Acc, T}, 0).

token_balance(I, L, Acc, T) ->
    Spent = lib_gas_ledger:get(I, {L, spent, Acc, T}, 0),
    #{
        <<"deposited">> => lib_gas_ledger:desk_get(I, {dep, Acc, T}, 0),
        <<"matched">> => lib_gas_ledger:get(I, {L, matched, Acc, T}, 0),
        <<"credited">> => lib_gas_ledger:get(I, {L, credit, Acc, T}, 0),
        <<"spent">> => Spent,
        <<"balance">> => credited(I, L, Acc, T) - Spent
    }.

%% @doc An account's own balance in PUSD units: its balance in the first
%% token of the pay order, at that token's rate.
own_balance(#{ account := undefined }) -> 0;
own_balance(#{ prices := undefined }) -> 0;
own_balance(#{ i := I, l := L, account := Acc, prices := Prices }) ->
    case tokens(Prices) of
        [] -> 0;
        [T | _] ->
            {Num, Den} = rate(Prices, T),
            max(0, token_balance_raw(I, L, Acc, T)) * Den div Num
    end.

pool_deposited(I, L, T) ->
    lib_gas_ledger:desk_get(I, {pooldep, T}, 0) + lib_gas_ledger:get(I, {L, poolcredit, T}, 0).

pool_balance(I, L, T) ->
    pool_deposited(I, L, T) - lib_gas_ledger:get(I, {L, pool, T}, 0).

%%% Prices

prices_of(I) -> lib_gas_ledger:desk_get(I, prices, undefined).

prices_version(undefined) -> null;
prices_version(#{ version := V }) -> V.

tokens(undefined) -> [];
tokens(#{ order := Order }) -> Order.

first_token(undefined) -> undefined;
first_token(Prices) ->
    case tokens(Prices) of
        [T | _] -> T;
        [] -> undefined
    end.

grant_tokens(Prices, undefined) -> tokens(Prices);
grant_tokens(Prices, Tok) ->
    case lists:member(Tok, tokens(Prices)) of
        true -> [Tok];
        false -> []
    end.

rate(#{ tokens := Tokens }, T) ->
    case maps:get(T, Tokens, undefined) of
        #{ rate := Rate } -> Rate;
        _ -> {1, 1}
    end.

token_name(#{ tokens := Tokens }, T) ->
    case maps:get(T, Tokens, undefined) of
        #{ id := ID } -> ID;
        _ -> T
    end.

token_metric(#{ prices := Prices }, T) ->
    case maps:get(T, maps:get(tokens, Prices), undefined) of
        #{ symbol := Symbol } when Symbol =/= <<>> -> Symbol;
        _ -> T
    end.

%% @doc A price in PUSD units in a token's units: `ceil(P * num / den)'.
units(Prices, T, Price) ->
    {Num, Den} = rate(Prices, T),
    ceil_div(Price * Num, Den).

ceil_div(A, B) when B > 0 -> (A + B - 1) div B.

%% @doc Return the first `{ok, ...}' that `Fun' gives for an element.
first_token(_Fun, []) -> no;
first_token(Fun, [X | Rest]) ->
    case Fun(X) of
        no -> first_token(Fun, Rest);
        Res -> Res
    end.

%% @doc Parse the desk's price table. Throws if it is not valid.
parse_prices(Raw) when is_map(Raw) ->
    Tokens =
        maps:from_list(
            [
                {
                    key(ID),
                    #{
                        id => ID,
                        symbol => hb_util:bin(field(<<"symbol">>, T, <<>>)),
                        decimals => int(field(<<"decimals">>, T, 0)),
                        rate => parse_rate(field(<<"rate">>, T, [1, 1]))
                    }
                }
            ||
                {ID, T} <- maps:to_list(as_map(field(<<"tokens">>, Raw, #{})))
            ]
        ),
    Order =
        [
            key(T)
        ||
            T <- as_list(field(<<"pay-order">>, Raw, [])),
            maps:is_key(key(T), Tokens)
        ],
    W = as_map(field(<<"welcome">>, Raw, #{})),
    M = as_map(field(<<"match">>, Raw, #{})),
    #{
        version => int(field(<<"version">>, Raw, 0)),
        tokens => Tokens,
        order => Order,
        classes =>
            maps:from_list(
                [{string:lowercase(C), nonneg(V)} || {C, V} <- maps:to_list(as_map(field(<<"classes">>, Raw, #{})))]
            ),
        processes =>
            maps:from_list(
                [{key(P), nonneg(V)} || {P, V} <- maps:to_list(as_map(field(<<"processes">>, Raw, #{})))]
            ),
        welcome =>
            #{
                writes => nonneg(field(<<"writes">>, W, 0)),
                per_ip_day => nonneg(field(<<"per-ip-day">>, W, 0)),
                per_v6_48_day => nonneg(field(<<"per-v6-48-day">>, W, 0)),
                per_node_hour => nonneg(field(<<"per-node-hour">>, W, 0)),
                needs_key =>
                    case field(<<"needs-key">>, W, null) of
                        NK when is_map(NK) ->
                            IDs = [hb_util:bin(P) || P <- as_list(field(<<"processes">>, NK, []))],
                            {
                                [key(P) || P <- IDs],
                                IDs,
                                hb_util:bin(field(<<"key">>, NK, <<>>)),
                                [hb_util:bin(A) || A <- as_list(field(<<"actions">>, NK, []))]
                            };
                        _ -> undefined
                    end
            },
        match =>
            #{
                percent => nonneg(field(<<"percent">>, M, 0)),
                cap => nonneg(field(<<"cap">>, M, 0))
            },
        free_reads =>
            [
                read_segments(
                    binary:replace(hb_util:bin(field(<<"path">>, Rule, <<>>)), <<"{process}">>,
                        hb_util:bin(field(<<"process">>, Rule, <<>>)), [global]))
            ||
                Rule0 <- as_list(field(<<"free-reads">>, Raw, [])),
                Rule <- [as_map(Rule0)]
            ],
        free =>
            [
                #{
                    process => key(field(<<"process">>, Rule, <<>>)),
                    action => hb_util:bin(field(<<"action">>, Rule, <<>>)),
                    recipient =>
                        case field(<<"recipient">>, Rule, null) of
                            null -> any;
                            R -> key(R)
                        end,
                    min => nonneg(field(<<"min-quantity">>, Rule, 0)),
                    balance_key =>
                        hb_util:bin(field(<<"balance-key">>, Rule, <<"balance-{address}">>))
                }
            ||
                Rule0 <- as_list(field(<<"free">>, Raw, [])),
                Rule <- [as_map(Rule0)]
            ]
    }.

parse_rate(Rate) ->
    case as_list(Rate) of
        [Num, Den] ->
            {N, D} = {int(Num), int(Den)},
            true = N > 0 andalso D > 0,
            {N, D};
        _ -> throw(invalid_rate)
    end.

%%% Desk

%% @doc The owner's periodic work: read the desk's published state, rebuild
%% the index, apply first-deposit matches, and set the gauges.
on_tick(I, Opts0) ->
    Opts = live_opts(Opts0),
    ensure_metrics(I, Opts),
    case hb_opts:get(gas_desk, undefined, Opts) of
        undefined -> ok;
        Desk -> catch refresh_desk(I, hb_util:bin(Desk), Opts)
    end,
    Mode = mode(Opts),
    catch refresh_spawners(I, Opts),
    Mode =/= off andalso (catch apply_matches(I, ledger(Mode))),
    chain_mode(Opts) == shadow andalso (catch apply_matches(I, ?CHAIN_LEDGER)),
    catch lib_gas_chain:sweep(I, Opts),
    Mode =/= off andalso warn_unread_desk(I, Opts),
    set_gauges(I, Mode),
    ok.

%% @doc Until the desk has been read there is no price table, and everything
%% passes free (fail-open). Say so once, as a warning; the refresh age gauge
%% counts from the instance's start meanwhile.
warn_unread_desk(I, Opts) ->
    case lib_gas_ledger:desk_get(I, refreshed_at, undefined) of
        undefined ->
            lib_gas_ledger:cache_insert_new(I, desk_warned, true, infinity) andalso
                ?event(warning,
                    {gas_desk_never_read,
                        {desk, hb_opts:get(gas_desk, undefined, Opts)},
                        {pricing, free_until_read}});
        _ -> ok
    end.

%% @doc The node's current options: they may change after the instance
%% starts.
live_opts(Opts) ->
    case hb_opts:get(http_server, no_server_ref, Opts) of
        no_server_ref -> Opts;
        _ ->
            case catch hb_http_server:get_opts(Opts) of
                Live when is_map(Live) -> Live;
                _ -> Opts
            end
    end.

refresh_desk(I, Desk, Opts) ->
    ReadOpts = Opts#{ <<"hashpath">> => ignore },
    case latest_state(Desk, ReadOpts) of
        {ok, Slot, State} ->
            case lib_gas_ledger:desk_get(I, slot, undefined) of
                Slot -> lib_gas_ledger:desk_replace(I, keep(I, [{refreshed_at, now_ms()}]));
                _ -> index_desk(I, Desk, Slot, hb_cache:ensure_loaded(State, ReadOpts), ReadOpts)
            end;
        Other ->
            ?event(gas_ledger, {desk_unreadable, {desk, Desk}, {result, Other}})
    end.

%% The index entries that do not change with the desk, with `Changes'.
keep(#{ desk := Desk }, Changes) ->
    Keys = [K || {K, _} <- Changes],
    [E || E = {K, _} <- ets:tab2list(Desk), not lists:member(K, Keys)] ++ Changes.

index_desk(I, Desk, Slot, State, Opts) ->
    RawPrices = published(<<"prices">>, State, Opts),
    {PricesEntries, Prices} =
        try parse_prices(RawPrices) of
            P -> {[{prices, P}, {prices_raw, RawPrices}], P}
        catch _:Reason ->
            ?event(gas_ledger, {invalid_prices, {reason, Reason}}),
            Old = prices_of(I),
            {[{prices, Old}, {prices_raw, lib_gas_ledger:desk_get(I, prices_raw, null)}], Old}
        end,
    Accounts = desk_accounts(State, Opts),
    Pool = as_map(published(<<"pool">>, State, Opts)),
    AccountEntries =
        lists:flatmap(
            fun({AccRaw, Rec0}) ->
                Acc = key(AccRaw),
                Rec = as_map(Rec0),
                [
                    {{dep, Acc, key(T)}, nonneg(N)}
                ||
                    {T, N} <- maps:to_list(as_map(field(<<"d">>, Rec, #{})))
                ]
            end,
            maps:to_list(Accounts)
        ),
    Grants =
        lists:foldl(
            fun({GranterRaw, Rec0}, Acc0) ->
                Granter = key(GranterRaw),
                lists:foldl(
                    fun({GranteeRaw, G}, Acc1) ->
                        case catch parse_grant(Granter, G) of
                            Grant when is_map(Grant) ->
                                Grantee = key(GranteeRaw),
                                Acc1#{ Grantee => [Grant | maps:get(Grantee, Acc1, [])] };
                            _ -> Acc1
                        end
                    end,
                    Acc0,
                    maps:to_list(as_map(field(<<"g">>, as_map(Rec0), #{})))
                )
            end,
            #{},
            maps:to_list(Accounts)
        ),
    GrantEntries =
        [
            {{grants, Grantee}, lists:sort(fun(A, B) -> maps:get(created, A) =< maps:get(created, B) end, Gs)}
        ||
            {Grantee, Gs} <- maps:to_list(Grants)
        ],
    PoolEntries = [{{pooldep, key(T)}, nonneg(N)} || {T, N} <- maps:to_list(Pool)],
    lib_gas_ledger:desk_replace(
        I,
        PricesEntries ++ AccountEntries ++ GrantEntries ++ PoolEntries ++
            [
                {desk, Desk},
                {slot, Slot},
                {refreshed_at, now_ms()},
                {depositors, [key(A) || A <- maps:keys(Accounts)]}
            ]
    ),
    _ = Prices,
    ok.

parse_grant(Granter, G) ->
    case as_list(G) of
        [Limit, Expires, Token, Created | _] ->
            #{
                granter => Granter,
                limit => nonneg(Limit),
                expires => opt_int(Expires),
                token => case Token of null -> undefined; <<>> -> undefined; T -> key(T) end,
                created => opt_int(Created)
            }
    end.

%% @doc The desk's accounts, one map. A desk whose `deskinfo' names
%% `buckets' publishes them in `accounts-0' .. `accounts-<buckets - 1>'; a desk
%% from before buckets publishes one `accounts' key. Every key read must be
%% there as a JSON object: an absent or unreadable one throws, so the last
%% index stands rather than its accounts reading as no deposits.
desk_accounts(State, Opts) ->
    case field(<<"buckets">>, as_map(published(<<"deskinfo">>, State, Opts)), undefined) of
        undefined -> desk_rows(<<"accounts">>, State, Opts);
        Raw ->
            N = int(Raw),
            (N >= 1 andalso N =< ?DESK_BUCKETS_MAX) orelse throw({desk_buckets, Raw}),
            lists:foldl(
                fun(B, Acc) ->
                    maps:merge(Acc, desk_rows(<<"accounts-", (integer_to_binary(B))/binary>>, State, Opts))
                end,
                #{},
                lists:seq(0, N - 1)
            )
    end.

desk_rows(Key, State, Opts) ->
    Value =
        case hb_maps:get(Key, State, undefined, Opts) of
            Bin when is_binary(Bin) -> catch hb_json:decode(Bin);
            Map when is_map(Map) -> hb_cache:ensure_all_loaded(hb_private:reset(Map), Opts);
            Other -> Other
        end,
    case Value of
        Decoded when is_map(Decoded) -> Decoded;
        _ ->
            ?event(warning, {gas_desk_accounts_unreadable, {key, Key}}),
            throw({desk_accounts_unreadable, Key})
    end.

%% @doc A published key of the desk, decoded from JSON if it is a string. An
%% absent key, or the node's HTML page for one, is empty.
published(Key, State, Opts) ->
    case hb_maps:get(Key, State, undefined, Opts) of
        Bin when is_binary(Bin) ->
            case catch hb_json:decode(Bin) of
                Decoded when is_map(Decoded); is_list(Decoded) -> Decoded;
                _ -> #{}
            end;
        Map when is_map(Map) -> hb_cache:ensure_all_loaded(hb_private:reset(Map), Opts);
        _ -> #{}
    end.

%% @doc Credit each wallet's first deposit with the match, once, from the pool.
apply_matches(I, L) ->
    case prices_of(I) of
        #{ match := #{ percent := Pct, cap := Cap } } = Prices when Pct > 0, Cap > 0 ->
            lists:foreach(
                fun(Acc) ->
                    case lib_gas_ledger:get(I, {L, matched_once, Acc}, undefined) of
                        undefined -> match(I, L, Prices, Acc, Pct, Cap);
                        _ -> ok
                    end
                end,
                lib_gas_ledger:desk_get(I, depositors, [])
            );
        _ -> ok
    end.

match(I, L, Prices, Acc, Pct, Cap) ->
    case [{T, D} || T <- tokens(Prices), (D = lib_gas_ledger:desk_get(I, {dep, Acc, T}, 0)) > 0] of
        [] -> ok;
        [{T, Deposit} | _] ->
            case lib_gas_ledger:insert_new(I, {{L, matched_once, Acc}, 0}) of
                false -> ok;
                true ->
                    Amount = min(Deposit * Pct div 100, units(Prices, T, Cap)),
                    case lib_gas_ledger:add_upto(I, {L, pool, T}, Amount, pool_deposited(I, L, T)) of
                        true ->
                            lib_gas_ledger:add(I, {L, poolhour, hour(), T}, Amount),
                            lib_gas_ledger:add(I, {L, matched, Acc, T}, Amount),
                            lib_gas_ledger:add(I, {L, matched_total, T}, Amount),
                            lib_gas_ledger:put(I, {L, matched_once, Acc}, Amount),
                            metric(I, inc, gas_charged_units_total,
                                [token_metric(#{ prices => Prices }, T), match], Amount);
                        false -> ok
                    end
            end
    end.

%%% Modes and instances

mode(Opts) ->
    case hb_opts:get(gas_mode, <<"shadow">>, Opts) of
        M when M == off; M == <<"off">> -> off;
        M when M == enforce; M == <<"enforce">> -> enforce;
        _ -> shadow
    end.

ledger(enforce) -> real;
ledger(_) -> shadow.

instance(Opts) -> lib_gas_ledger:instance(Opts, fun on_tick/2, fun durable/1).

%% @doc The rows written to the store: balances and what was spent from them
%% (spent, grant usage, pool spending, top-ups), matches, and welcome grants.
%% IP limits and hourly counts are in memory only: a restart resets them.
durable({_, Tag, _}) when Tag == nodehour; Tag == issued -> false;
durable({_, Tag, _, _}) when Tag == ipday; Tag == v6day; Tag == poolhour -> false;
durable({_, freeq, _, _, _}) -> false;
% A chain in flight, its hold, and the recent ones: memory only (a restart
% releases every hold). Its rollup and estimate are kept.
durable({_, Tag, _}) when Tag == chain; Tag == cleft; Tag == cdrawn; Tag == cbacked;
        Tag == cfly; Tag == cseen; Tag == held; Tag == crec -> false;
durable({_, cbeyond, _}) -> false;
durable({_, crecent_n}) -> false;
durable({_, cfwd, _, _}) -> false;
durable(_) -> true.

request_of(Req, Opts) ->
    hb_maps:get(<<"request">>, Req, #{}, Opts#{ <<"hashpath">> => ignore }).

refused(I, enforce, Reason) -> metric(I, inc, gas_refused_total, [Reason]);
refused(I, _, Reason) -> metric(I, inc, gas_shadow_would_refuse_total, [Reason]).

%%% Metrics

ensure_metrics(I, Opts) ->
    case lib_gas_ledger:cache_get(I, metrics) of
        {ok, _} -> ok;
        not_found ->
            Enabled = hb_opts:get(prometheus, not hb_features:test(), Opts) == true,
            Enabled andalso declare_metrics(),
            lib_gas_ledger:cache_put(I, metrics, Enabled)
    end.

declare_metrics() ->
    Counter =
        fun(Name, Labels, Help) ->
            hb_prometheus:declare(counter, [{name, Name}, {labels, Labels}, {help, Help}])
        end,
    Counter(gas_charges_total, [class, kind], "Charged requests, by class and payer kind."),
    Counter(gas_charged_units_total, [token, kind], "Units charged, by token and payer kind."),
    Counter(gas_refused_total, [reason], "Requests refused for gas, by reason."),
    Counter(gas_shadow_would_charge_units_total, [], "Units shadow mode would have charged."),
    Counter(gas_shadow_would_refuse_total, [reason], "Requests shadow mode would have refused."),
    Counter(gas_welcome_issued_total, [], "Welcome grants issued."),
    Counter(gas_hook_errors_total, [], "Crashes of the on/schedule handler."),
    Counter(gas_chain_units_total, [kind],
        "Chain units: drawn from holds, backed by grants to a sender, forwarded to a peer."),
    Counter(gas_chain_refused_total, [reason, mode], "Chain roots refused (shadow: would refuse)."),
    Counter(gas_chain_ended_total, [reason, mode], "Chain messages ended (shadow: would end)."),
    Counter(gas_chain_released_total, [reason], "Chains released, quiet or idle."),
    Counter(gas_chain_orphans_total, [], "Hops of a chain this node does not know."),
    Counter(gas_tick_timeouts_total, [], "Ledger ticks killed for running past their deadline."),
    hb_prometheus:declare(gauge,
        [{name, gas_pool_balance_units}, {labels, [token]}, {help, "Sponsor pool balance."}]),
    hb_prometheus:declare(gauge,
        [{name, gas_desk_refresh_age_seconds}, {help, "Age of the desk state in use."}]),
    hb_prometheus:declare(histogram,
        [
            {name, gas_charge_seconds},
            {buckets, [0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1]},
            {help, "Time to apply a charge."}
        ]).

metric(I, Op, Name, Labels) -> metric(I, Op, Name, Labels, 1).
metric(I, Op, Name, Labels, Value) ->
    case lib_gas_ledger:cache_get(I, metrics) of
        {ok, true} ->
            Bins = [hb_util:bin(Label) || Label <- Labels],
            case Op of
                inc -> hb_prometheus:inc(counter, Name, Bins, Value);
                observe -> hb_prometheus:observe(Value, Name, Bins)
            end;
        _ -> ok
    end.

set_gauges(I, Mode) ->
    case lib_gas_ledger:cache_get(I, metrics) of
        {ok, true} ->
            L = ledger(Mode),
            Prices = prices_of(I),
            [
                catch prometheus_gauge:set(gas_pool_balance_units,
                    [token_metric(#{ prices => Prices }, T)], pool_balance(I, L, T))
            ||
                T <- tokens(Prices)
            ],
            catch prometheus_gauge:set(gas_desk_refresh_age_seconds, refresh_age(I));
        _ -> ok
    end.

%% @doc Seconds since the desk was last read. Never read: the age of the
%% instance, which has priced everything at 0 since it started.
refresh_age(I) ->
    At = lib_gas_ledger:desk_get(I, refreshed_at, maps:get(started, I)),
    (now_ms() - At) / 1000.

%%% Values

%% @doc The form an account or process ID is compared in: the address of an
%% Arweave committer URI, lowercased. A published map may have lowercased its
%% keys on the way, so both sides are lowercased.
key(undefined) -> undefined;
key(null) -> undefined;
key(V) when is_binary(V) -> string:lowercase(hb_util:committer_address(V));
key(V) -> key(hb_util:bin(V)).

%% @doc A tag of a message, matching its name with `-' and `_' removed and
%% case ignored, as the name may arrive either way. Two keys that match (say
%% `a-ction' and `action') make the tag `ambiguous': a process may read
%% either, so it matches no rule.
tag(Name, Msg, _Opts) when is_map(Msg) ->
    Want = norm_name(Name),
    case [V || {K, V} <- maps:to_list(Msg), is_binary(K), norm_name(K) == Want] of
        [V] when is_binary(V) -> V;
        [_, _ | _] -> ambiguous;
        _ -> undefined
    end;
tag(_, _, _) -> undefined.

norm_name(Name) ->
    string:lowercase(binary:replace(Name, [<<"-">>, <<"_">>], <<>>, [global])).

field(Key, Map, Default) when is_map(Map) ->
    case maps:find(Key, Map) of
        {ok, V} -> V;
        error ->
            case maps:find(binary:replace(Key, <<"-">>, <<"_">>, [global]), Map) of
                {ok, V} -> V;
                error -> Default
            end
    end;
field(_, _, Default) -> Default.

as_map(M) when is_map(M) -> M;
as_map(_) -> #{}.

as_list(L) when is_list(L) -> L;
as_list(M) when is_map(M) ->
    [V || {_, V} <- lists:keysort(1, [{int(K), V} || {K, V} <- maps:to_list(M)])];
as_list(_) -> [].

%% @doc An integer, from an integer, a string of digits, or a float with no
%% fraction. Anything else throws.
int(N) when is_integer(N) -> N;
int(F) when is_float(F), F == trunc(F) -> trunc(F);
int(B) when is_binary(B) -> binary_to_integer(string:trim(B));
int(L) when is_list(L) -> list_to_integer(L);
int(V) -> throw({not_an_integer, V}).

nonneg(V) ->
    case catch int(V) of
        N when is_integer(N), N >= 0 -> N;
        _ -> 0
    end.

opt_int(null) -> 0;
opt_int(undefined) -> 0;
opt_int(V) -> nonneg(V).

now_ms() -> erlang:system_time(millisecond).
day() -> erlang:system_time(second) div 86400.
hour() -> erlang:system_time(second) div 3600.

%%% Tests

-define(PRICE, 50).

%% A price table: PUSD only, 50 units a write, a welcome of `Writes'.
test_prices(Token, Desk, Overrides) ->
    maps:merge(
        #{
            <<"version">> => 1,
            <<"tokens">> =>
                #{ Token => #{ <<"symbol">> => <<"PUSD">>, <<"decimals">> => 6, <<"rate">> => [1, 1] } },
            <<"pay-order">> => [Token],
            <<"classes">> =>
                #{ <<"write">> => ?PRICE, <<"read-signed">> => 1, <<"read">> => 0, <<"spawn">> => 1000000 },
            <<"processes">> => #{},
            <<"welcome">> =>
                #{
                    <<"writes">> => 3, <<"per-ip-day">> => 2, <<"per-v6-48-day">> => 10,
                    <<"per-node-hour">> => 300, <<"needs-key">> => null
                },
            <<"match">> => #{ <<"percent">> => 0, <<"cap">> => 0 },
            <<"surcharge">> => null,
            <<"free">> =>
                [#{ <<"process">> => Token, <<"action">> => <<"Transfer">>, <<"recipient">> => Desk }]
        },
        Overrides
    ).

new_id() -> hb_util:human_id(crypto:strong_rand_bytes(32)).

address(Wallet) -> hb_util:human_id(ar_wallet:to_address(Wallet)).

%% Options for a test ledger with its own store, name, desk and token.
test_opts(Extra) ->
    Host = ar_wallet:new(),
    Token = new_id(),
    Desk = new_id(),
    Opts =
        maps:merge(
            #{
                <<"store">> => [hb_test_utils:test_store(hb_store_lmdb)],
                <<"priv-wallet">> => Host,
                <<"operator">> => address(Host),
                <<"gas-node-name">> => <<"test-", (new_id())/binary>>,
                <<"gas-desk">> => Desk,
                <<"gas-mode">> => <<"enforce">>,
                <<"scheduler-publish-remote">> => false,
                gas_test_token => Token
            },
            Extra
        ),
    Opts.

token(Opts) -> maps:get(gas_test_token, Opts).
desk_id(Opts) -> hb_opts:get(gas_desk, undefined, Opts).

%% Publish a desk state at the next slot and have the ledger read it.
set_desk(Opts, Accounts, Pool) -> set_desk(Opts, Accounts, Pool, #{}).
set_desk(Opts, Accounts, Pool, PriceOverrides) ->
    Desk = desk_id(Opts),
    Slot = erlang:unique_integer([positive, monotonic]),
    State = #{
        <<"prices">> => hb_json:encode(test_prices(token(Opts), Desk, PriceOverrides)),
        <<"accounts">> => hb_json:encode(Accounts),
        <<"pool">> => hb_json:encode(Pool)
    },
    {ok, _} = lib_process_cache:write(Desk, Slot, State, Opts),
    ok = lib_gas_ledger:tick(instance(Opts)),
    ok.

%% Publish a desk state with its accounts in `N' buckets, as gas-desk.lua
%% does, leaving out bucket `Missing' (or `none'). `Extra' is laid over it.
set_desk_buckets(Opts, Accounts, N, Missing, Extra) ->
    Desk = desk_id(Opts),
    Slot = erlang:unique_integer([positive, monotonic]),
    Buckets =
        maps:fold(
            fun(A, Row, Acc) ->
                B = erlang:phash2(A, N),
                Acc#{ B => (maps:get(B, Acc, #{}))#{ A => Row } }
            end,
            maps:from_list([{B, #{}} || B <- lists:seq(0, N - 1)]),
            Accounts
        ),
    State =
        maps:merge(
            maps:from_list(
                [
                    {<<"accounts-", (integer_to_binary(B))/binary>>, hb_json:encode(Rows)}
                ||
                    {B, Rows} <- maps:to_list(Buckets), B =/= Missing
                ]
            ),
            maps:merge(
                #{
                    <<"prices">> => hb_json:encode(test_prices(token(Opts), Desk, #{})),
                    <<"pool">> => hb_json:encode(#{}),
                    <<"deskinfo">> => hb_json:encode(#{ <<"buckets">> => N })
                },
                Extra
            )
        ),
    {ok, _} = lib_process_cache:write(Desk, Slot, State, Opts),
    ok = lib_gas_ledger:tick(instance(Opts)),
    ok.

deposit(Opts, Address, Amount) -> #{ Address => #{ <<"d">> => #{ token(Opts) => Amount } } }.

%% A signed write to `Target', as the HTTP server gives it to p4: the signed
%% item with the unsigned path, method and client IP.
write_req(Wallet, Target) -> write_req(Wallet, Target, #{}).
write_req(Wallet, Target, Tags) ->
    write_req(Wallet, Target, Tags, <<"10.0.0.1">>).
write_req(Wallet, Target, Tags, IP) ->
    Item =
        hb_message:commit(
            maps:merge(
                #{ <<"target">> => Target, <<"action">> => <<"Ping">>,
                    <<"nonce">> => integer_to_binary(erlang:unique_integer()) },
                Tags
            ),
            #{ <<"priv-wallet">> => Wallet },
            <<"ans104@1.0">>
        ),
    hb_private:set(
        Item#{
            <<"path">> => <<"/", Target/binary, "~process@1.0/schedule">>,
            <<"method">> => <<"POST">>
        },
        <<"ip">>,
        IP,
        #{}
    ).

%% p4's admission check for a request.
admit(Request, Opts) ->
    balance(#{}, #{ <<"target">> => <<"x">>, <<"request">> => Request }, Opts).

%% A write as the ledger charges it: the scheduler offers the signed item to
%% the `on/schedule' hook, as it came over HTTP with the client's IP, before
%% it assigns it to its target. `{ok, true}' when it may be assigned.
write(Request, Opts) -> write(Request, #{}, Opts).
write(Request, Extra, Opts) ->
    Msg = maps:without([<<"path">>, <<"method">>, <<"priv">>], Request),
    Priv =
        case hb_private:get(<<"ip">>, Request, undefined, #{}) of
            undefined -> #{};
            IP -> #{ <<"ip">> => IP }
        end,
    HookReq =
        maps:merge(
            #{
                <<"source">> => <<"http">>,
                <<"body">> => Msg,
                <<"process">> => maps:get(<<"target">>, Msg, new_id()),
                <<"priv">> => Priv#{ <<"hook-caller">> => <<"kernel">> }
            },
            Extra
        ),
    case schedule(#{}, HookReq, Opts) of
        {ok, _} -> {ok, true};
        Error -> Error
    end.

node_charge(Request, Price, Opts) ->
    charge(
        #{},
        hb_message:commit(
            #{ <<"path">> => <<"charge">>, <<"quantity">> => Price, <<"request">> => Request },
            Opts
        ),
        Opts
    ).

%% p4's charge as the kernel, as it calls a ledger in this VM.
kernel_charge(Request, Price, Opts) ->
    charge(
        #{},
        #{
            <<"path">> => <<"charge">>, <<"quantity">> => Price, <<"request">> => Request,
            <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> }
        },
        Opts
    ).

spent(Opts, Wallet) -> spent(Opts, Wallet, real).
spent(Opts, Wallet, L) ->
    lib_gas_ledger:get(instance(Opts), {L, spent, key(address(Wallet)), key(token(Opts))}, 0).

account_json(Opts, Wallet) ->
    {ok, #{ <<"body">> := Body }} =
        account(#{}, #{ <<"account">> => address(Wallet) }, Opts),
    hb_json:decode(Body).

%% @doc A payer is named only by a private-key signature that verifies: an
%% HMAC or a rewritten committer is no one, and a node-signed charge whose
%% request names a victim that way is refused.
hmac_impersonation_refused_test() ->
    Opts = test_opts(#{}),
    Victim = ar_wallet:new(),
    Attacker = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(Victim), 1000), #{}),
    VictimURI = hb_test_utils:committer(Victim),
    Target = new_id(),
    Req =
        hb_private:set(
            hb_message:commit(
                #{ <<"path">> => <<"/", Target/binary, "~process@1.0/compute">>,
                    <<"method">> => <<"POST">>, <<"target">> => Target },
                #{ <<"priv-wallet">> => Attacker }
            ),
            <<"ip">>, <<"10.0.0.9">>, #{}
        ),
    ?assertEqual([hb_test_utils:committer(Attacker)], payers(Req, Opts)),
    #{ <<"commitments">> := Comms } = Req,
    Forge =
        fun(Changes) ->
            Req#{
                <<"commitments">> =>
                    maps:map(fun(_, C) -> maps:merge(C, Changes) end, Comms)
            }
        end,
    Forged = Forge(#{ <<"committer">> => VictimURI }),
    ForgedHMAC = Forge(#{ <<"committer">> => VictimURI, <<"type">> => <<"hmac-sha256">> }),
    ?assert(lists:member(VictimURI, hb_message:signers(ForgedHMAC, Opts))),
    ?assertEqual([], payers(Forged, Opts)),
    ?assertEqual([], payers(ForgedHMAC, Opts)),
    % The node's signature over a request with a forged commitment does not
    % verify (403); if it did, the forged request would have no payer (400).
    ?assertMatch({error, #{ <<"status">> := S }} when S == 400; S == 403,
        node_charge(ForgedHMAC, ?PRICE, Opts)),
    ?assertMatch({error, #{ <<"status">> := S }} when S == 400; S == 403,
        node_charge(Forged, ?PRICE, Opts)),
    % A forged signature names no payer: refused (0); an HMAC is no signature,
    % so the request is a plain read.
    ?assertEqual({ok, 0}, admit(Forged, Opts)),
    ?assertEqual({ok, true}, admit(ForgedHMAC, Opts)),
    ?assertEqual(0, spent(Opts, Victim)),
    % A charge the kernel makes needs no signature.
    ?assertMatch({error, #{ <<"status">> := 400 }},
        charge(#{}, #{ <<"path">> => <<"charge">>, <<"quantity">> => ?PRICE,
            <<"request">> => ForgedHMAC, <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } }, Opts)),
    % A charge that the node did not sign is refused.
    ?assertMatch(
        {error, #{ <<"status">> := 403 }},
        charge(#{},
            hb_message:commit(
                #{ <<"path">> => <<"charge">>, <<"quantity">> => 1,
                    <<"request">> => write_req(Victim, new_id()) },
                #{ <<"priv-wallet">> => Attacker }
            ),
            Opts)
    ).

%% @doc Own balance first, then grants oldest first, then 402. The welcome
%% grant is for wallets never seen, so a depositor does not get it.
payer_order_and_grants_test() ->
    Opts = test_opts(#{}),
    A = ar_wallet:new(),
    G1 = ar_wallet:new(),
    G2 = ar_wallet:new(),
    Now = erlang:system_time(millisecond),
    Accounts =
        maps:merge(
            deposit(Opts, address(A), 2 * ?PRICE),
            #{
                address(G1) =>
                    #{
                        <<"d">> => #{ token(Opts) => 1000 },
                        <<"g">> => #{ address(A) => [?PRICE, 0, null, 2] }
                    },
                address(G2) =>
                    #{
                        <<"d">> => #{ token(Opts) => 1000 },
                        <<"g">> => #{ address(A) => [2 * ?PRICE, Now + 60000, token(Opts), 1] }
                    }
            }
        ),
    set_desk(Opts, Accounts, #{ token(Opts) => 100000 }),
    Write = fun() -> write(write_req(A, new_id()), Opts) end,
    % The node-signed path (a ledger reached through a signature) charges too.
    ?assertEqual({ok, true}, node_charge(write_req(A, new_id()), ?PRICE, Opts)),
    ?assertEqual({ok, true}, Write()),
    ?assertEqual(2 * ?PRICE, spent(Opts, A)),
    % Own balance is gone: G2's grant is older (created 1), so it pays first.
    ?assertEqual({ok, true}, Write()),
    ?assertEqual({ok, true}, Write()),
    ?assertEqual(2 * ?PRICE, spent(Opts, G2)),
    ?assertEqual(0, spent(Opts, G1)),
    ?assertEqual({ok, true}, Write()),
    ?assertEqual(?PRICE, spent(Opts, G1)),
    % Every grant is at its limit, and A has deposited before: 402.
    ?assertMatch({error, #{ <<"status">> := 402, <<"balance">> := 0 }}, Write()),
    #{ <<"grants-received">> := Grants } = account_json(Opts, A),
    ?assertEqual(2, length(Grants)),
    % An expired grant pays nothing.
    B = ar_wallet:new(),
    set_desk(Opts,
        maps:merge(deposit(Opts, address(B), 1), #{
            address(G1) => #{ <<"d">> => #{ token(Opts) => 1000 },
                <<"g">> => #{ address(B) => [1000, Now - 1, null, 3] } } }),
        #{ token(Opts) => 100000 }),
    ?assertMatch({error, #{ <<"status">> := 402 }}, write(write_req(B, new_id()), Opts)).

%% @doc A site's session key: a key with no deposit of its own, granted a
%% small limit by its user, signs the user's own-data reads (a signed custom
%% header, as a browser sends it). The grant pays each read until its limit;
%% revoked or expired, it pays nothing and the read is refused at admission.
session_key_reads_paid_by_grant_test() ->
    Opts = test_opts(#{}),
    User = ar_wallet:new(),
    Key = ar_wallet:new(),
    Now = erlang:system_time(millisecond),
    Granted =
        fun(Expires) ->
            #{
                address(User) =>
                    #{
                        <<"d">> => #{ token(Opts) => 1000 },
                        <<"g">> => #{ address(Key) => [3, Expires, null, 1] }
                    }
            }
        end,
    set_desk(Opts, Granted(Now + 60000), #{}),
    Read =
        fun() ->
            hb_message:commit(
                #{ <<"path">> => <<"/x~process@1.0/now/player-u">>, <<"method">> => <<"GET">>,
                    <<"x-read">> => <<"1">> },
                #{ <<"priv-wallet">> => Key }
            )
        end,
    Admit = fun() -> balance(#{}, #{ <<"request">> => Read(), <<"target">> => <<"x">> }, Opts) end,
    ?assertEqual({ok, 1}, estimate(#{}, #{ <<"request">> => Read() }, Opts)),
    ?assertEqual({ok, true}, Admit()),
    [?assertEqual({ok, true}, node_charge(Read(), 1, Opts)) || _ <- lists:seq(1, 3)],
    ?assertEqual(3, spent(Opts, User)),
    ?assertEqual(0, spent(Opts, Key)),
    % The limit is reached: the user's balance is not touched past it.
    ?assertEqual({ok, 0}, Admit()),
    ?assertMatch({error, #{ <<"status">> := 402 }}, node_charge(Read(), 1, Opts)),
    ?assertEqual(3, spent(Opts, User)),
    % Revoked (the desk drops the row): nothing pays.
    set_desk(Opts, deposit(Opts, address(User), 1000), #{}),
    ?assertEqual({ok, 0}, Admit()),
    ?assertMatch({error, #{ <<"status">> := 402 }}, node_charge(Read(), 1, Opts)),
    % Expired: nothing pays either.
    set_desk(Opts, Granted(Now - 1), #{}),
    ?assertEqual({ok, 0}, Admit()),
    ?assertMatch({error, #{ <<"status">> := 402 }}, node_charge(Read(), 1, Opts)).

%% @doc The welcome grant: `writes' writes once, paid by the pool, limited by
%% IP, IPv6 /48 and node-hour, and only with the `needs-key' -- except for the
%% write that creates the key.
welcome_grant_test() ->
    Opts = test_opts(#{}),
    Token = token(Opts),
    set_desk(Opts, #{}, #{ Token => 100000 }),
    New = ar_wallet:new(),
    Target = new_id(),
    W = fun(Wallet, IP) -> write(write_req(Wallet, Target, #{}, IP), Opts) end,
    [?assertEqual({ok, true}, W(New, <<"10.0.0.1">>)) || _ <- lists:seq(1, 3)],
    ?assertMatch({error, #{ <<"status">> := 402 }}, W(New, <<"10.0.0.1">>)),
    ?assertEqual(0, spent(Opts, New)),
    I = instance(Opts),
    ?assertEqual(3 * ?PRICE, lib_gas_ledger:get(I, {real, pool, key(Token)}, 0)),
    ?assertMatch(#{ <<"welcome">> := #{ <<"granted">> := 3, <<"left">> := 0 } },
        account_json(Opts, New)),
    % A second wallet from the same IP is the last one today (2 per IP).
    ?assertEqual({ok, true}, W(ar_wallet:new(), <<"10.0.0.1">>)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, W(ar_wallet:new(), <<"10.0.0.1">>)),
    ?assertEqual({ok, true}, W(ar_wallet:new(), <<"10.0.0.2">>)),
    % IPv6: 2 per address, 10 per /48.
    V6 = fun(N) -> iolist_to_binary(io_lib:format("2001:db8:1::~.16b", [N])) end,
    [?assertEqual({ok, true}, W(ar_wallet:new(), V6(N))) || N <- lists:seq(1, 10)],
    ?assertMatch({error, #{ <<"status">> := 402 }}, W(ar_wallet:new(), V6(11))),
    % A request with no client IP gets no welcome.
    NoIP = maps:remove(<<"priv">>, write_req(ar_wallet:new(), Target)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, write(NoIP, Opts)),
    % The node-hour limit.
    Opts2 = test_opts(#{}),
    set_desk(Opts2, #{}, #{ token(Opts2) => 100000 },
        #{ <<"welcome">> => #{ <<"writes">> => 1, <<"per-ip-day">> => 5,
            <<"per-v6-48-day">> => 5, <<"per-node-hour">> => 2 } }),
    W2 = fun(IP) -> write(write_req(ar_wallet:new(), Target, #{}, IP), Opts2) end,
    ?assertEqual({ok, true}, W2(<<"10.0.1.1">>)),
    ?assertEqual({ok, true}, W2(<<"10.0.1.2">>)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, W2(<<"10.0.1.3">>)),
    % An empty pool gives no welcome.
    Opts3 = test_opts(#{}),
    set_desk(Opts3, #{}, #{}),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        write(write_req(ar_wallet:new(), Target), Opts3)).

%% @doc With `needs-key', a wallet without the published key gets no welcome,
%% except for a write to one of its processes whose action is in `actions'.
%% The key may be on any of the processes (a sharded game's shards).
welcome_needs_key_test() ->
    Opts = test_opts(#{}),
    Game = new_id(),
    Shard2 = new_id(),
    NeedsKey =
        #{ <<"welcome">> =>
            #{ <<"writes">> => 3, <<"per-ip-day">> => 10, <<"per-v6-48-day">> => 10,
                <<"per-node-hour">> => 300,
                <<"needs-key">> =>
                    #{ <<"processes">> => [Game, Shard2], <<"key">> => <<"player-{address}">>,
                        <<"actions">> => [<<"Join">>] } } },
    set_desk(Opts, #{}, #{ token(Opts) => 100000 }, NeedsKey),
    Player = ar_wallet:new(),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        write(write_req(Player, Game), Opts)),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        write(write_req(Player, new_id(), #{ <<"action">> => <<"Join">> }), Opts)),
    ?assertEqual({ok, true},
        write(write_req(Player, Game, #{ <<"action">> => <<"Join">> }), Opts)),
    ?assertEqual({ok, true}, write(write_req(Player, Game), Opts)),
    % A `Join' to the second process is welcomed too.
    ?assertEqual({ok, true},
        write(write_req(ar_wallet:new(), Shard2, #{ <<"action">> => <<"Join">> }), Opts)),
    % A wallet whose key either process publishes qualifies for any write.
    Known = ar_wallet:new(),
    {ok, _} =
        lib_process_cache:write(Shard2, 1,
            #{ <<"player-", (address(Known))/binary>> => <<"{}">> }, Opts),
    ?assertEqual({ok, true}, write(write_req(Known, new_id()), Opts)).

%% @doc The first deposit is matched once, from the pool, up to the cap.
match_once_test() ->
    Opts = test_opts(#{}),
    A = ar_wallet:new(),
    B = ar_wallet:new(),
    Token = token(Opts),
    Pool = #{ Token => 1500 },
    Match = #{ <<"match">> => #{ <<"percent">> => 100, <<"cap">> => 1000 } },
    set_desk(Opts, maps:merge(deposit(Opts, address(A), 400), deposit(Opts, address(B), 5000)), Pool, Match),
    #{ <<"balances">> := #{ Token := BalA } } = account_json(Opts, A),
    ?assertMatch(#{ <<"deposited">> := 400, <<"matched">> := 400, <<"balance">> := 800 }, BalA),
    #{ <<"balances">> := #{ Token := BalB } } = account_json(Opts, B),
    ?assertMatch(#{ <<"matched">> := 1000 }, BalB),
    % More deposits are not matched again.
    set_desk(Opts, maps:merge(deposit(Opts, address(A), 900), deposit(Opts, address(B), 5000)), Pool, Match),
    #{ <<"balances">> := #{ Token := BalA2 } } = account_json(Opts, A),
    ?assertMatch(#{ <<"deposited">> := 900, <<"matched">> := 400 }, BalA2),
    % The pool had 1,500: a third depositor gets the 100 that is left.
    C = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(C), 500), Pool, Match),
    #{ <<"balances">> := #{ Token := BalC } } = account_json(Opts, C),
    ?assertMatch(#{ <<"matched">> := 0 }, BalC),
    {ok, #{ <<"body">> := PoolJSON }} = pool(#{}, #{}, Opts),
    ?assertMatch(#{ <<"matched-total">> := 1400 }, hb_json:decode(PoolJSON)).

%% @doc p4 prices reads only: a read is free, a signed read costs its class,
%% and no write costs anything at p4, however its path is spelled -- every
%% write is charged at assignment, at its class times its target's
%% multiplier.
classes_test() ->
    Opts = test_opts(#{}),
    Token = token(Opts),
    Broke = ar_wallet:new(),
    Heavy = new_id(),
    set_desk(Opts, deposit(Opts, address(Broke), 1000), #{},
        #{
            <<"processes">> => #{ Heavy => 15000 },
            <<"free-reads">> =>
                [
                    #{ <<"process">> => Heavy, <<"path">> => <<"/{process}~process@1.0/now/catalog">> },
                    #{ <<"process">> => Heavy, <<"path">> => <<"/{process}~process@1.0/now/book-*">> },
                    #{ <<"path">> => <<"/~gas-ledger@1.0/prices">> }
                ]
        }),
    Estimate = fun(Req, O) -> estimate(#{}, #{ <<"request">> => Req }, O) end,
    SignedRead =
        hb_message:commit(#{ <<"path">> => <<"/x~process@1.0/compute">>, <<"method">> => <<"POST">> },
            #{ <<"priv-wallet">> => Broke }),
    ?assertEqual({ok, 1}, Estimate(SignedRead, Opts)),
    SignedGet =
        fun(P, M) -> hb_message:commit(#{ <<"path">> => P, <<"method">> => M }, #{ <<"priv-wallet">> => Broke }) end,
    % A read on the desk's `free-reads' list is free, signed or not, whatever its query.
    [
        ?assertEqual({ok, 0}, Estimate(SignedGet(P, <<"GET">>), Opts))
    ||
        P <- [<<"/", Heavy/binary, "~process@1.0/now/catalog">>, <<"/", Heavy/binary, "~process@1.0/now/catalog?x=1">>,
            <<"/", Heavy/binary, "~process@1.0/now/book-rune">>, <<"/~gas-ledger@1.0/prices">>]
    ],
    % Anything else keeps its class price: another key, another process, the
    % same key under a deeper path, a dry-run on a listed path.
    [
        ?assertMatch({ok, P} when P > 0, Estimate(SignedGet(Path, M), Opts))
    ||
        {Path, M} <- [
            {<<"/", Heavy/binary, "~process@1.0/now/player-abc">>, <<"GET">>},
            {<<"/x~process@1.0/now/catalog">>, <<"GET">>},
            {<<"/", Heavy/binary, "~process@1.0/now/book-rune/x">>, <<"GET">>},
            {<<"/", Heavy/binary, "~process@1.0/compute&slot=9/results">>, <<"GET">>},
            {<<"/", Heavy/binary, "~process@1.0/now/catalog">>, <<"POST">>}
        ]
    ],
    ?assertEqual({ok, 0}, Estimate(#{ <<"path">> => <<"/x/now">> }, Opts)),
    % An unsigned GET push waits for the node's own delivery: a read, free.
    PushRead = #{ <<"path">> => <<"/", (new_id())/binary, "~process@1.0/push&slot=3">>, <<"method">> => <<"GET">> },
    ?assertEqual({ok, 0}, Estimate(PushRead, Opts)),
    % Writes and spawns: nothing at p4, however the path names the key.
    Spellings =
        [<<"/schedule">>, <<"/schedule=1">>, <<"/schedule.x">>, <<"/\"schedule\"">>, <<"/push">>],
    [
        ?assertMatch({ok, P} when P =< 1,
            Estimate((write_req(Broke, Token))#{
                <<"path">> => <<"/", Token/binary, "~process@1.0", S/binary>> }, Opts))
    ||
        S <- Spellings
    ],
    ?assertEqual({ok, 0}, Estimate(write_req(Broke, new_id(), #{ <<"type">> => <<"Process">> }), Opts)),
    % Exempt signers are free.
    Exempt = test_opts(#{ <<"gas-exempt-signers">> => [address(Broke)] }),
    set_desk(Exempt, #{}, #{}),
    ?assertEqual({ok, 0}, Estimate(SignedRead, Exempt)),
    % At assignment: a write costs its class at its target's multiplier.
    {ok, true} = write(write_req(Broke, Heavy), Opts),
    ?assertEqual(75, spent(Opts, Broke)),
    {ok, true} = write(write_req(Broke, new_id()), Opts),
    ?assertEqual(75 + ?PRICE, spent(Opts, Broke)).

%% @doc A read that did not succeed is priced 0.
failed_read_costs_nothing_test() ->
    Opts = test_opts(#{}),
    A = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(A), 1000), #{}),
    Req = hb_message:commit(#{ <<"path">> => <<"/x~process@1.0/compute">>, <<"method">> => <<"POST">> },
        #{ <<"priv-wallet">> => A }),
    ?assertEqual({ok, 1}, price(#{}, #{ <<"request">> => Req, <<"status">> => 200 }, Opts)),
    ?assertEqual({ok, 0}, price(#{}, #{ <<"request">> => Req, <<"status">> => 404 }, Opts)),
    ?assertEqual({ok, 0}, price(#{}, #{ <<"request">> => Req, <<"status">> => 500 }, Opts)).

%% @doc Shadow mode never refuses and never touches real balances; enforce
%% refuses with 402.
shadow_and_enforce_test() ->
    Opts = test_opts(#{ <<"gas-mode">> => <<"shadow">> }),
    A = ar_wallet:new(),
    Broke = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(A), ?PRICE), #{}),
    ?assertEqual({ok, true}, write(write_req(A, new_id()), Opts)),
    ?assertEqual({ok, true}, write(write_req(A, new_id()), Opts)),
    ?assertEqual({ok, true}, write(write_req(Broke, new_id()), Opts)),
    ?assertEqual(0, spent(Opts, A, real)),
    ?assertEqual(?PRICE, spent(Opts, A, shadow)),
    ?assertMatch(#{ <<"mode">> := <<"shadow">> }, account_json(Opts, A)),
    Enforce = Opts#{ <<"gas-mode">> => <<"enforce">> },
    ?assertEqual({ok, true}, write(write_req(A, new_id()), Enforce)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, write(write_req(A, new_id()), Enforce)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, write(write_req(Broke, new_id()), Enforce)),
    ?assertEqual(?PRICE, spent(Opts, A, real)),
    ?assertEqual(?PRICE, spent(Opts, A, shadow)),
    Off = Opts#{ <<"gas-mode">> => <<"off">> },
    ?assertEqual({ok, 0}, estimate(#{}, #{ <<"request">> => write_req(Broke, new_id()) }, Off)).

%% @doc The operator can credit an account or the pool; nobody else can.
topup_test() ->
    Opts = test_opts(#{}),
    set_desk(Opts, #{}, #{}),
    A = ar_wallet:new(),
    TopUp =
        fun(Wallet, Account) ->
            topup(#{},
                hb_message:commit(
                    #{ <<"type">> => <<"gas-topup">>, <<"account">> => Account, <<"amount">> => 2 * ?PRICE },
                    #{ <<"priv-wallet">> => Wallet }),
                Opts)
        end,
    ?assertMatch({error, #{ <<"status">> := 403 }}, TopUp(A, address(A))),
    ?assertEqual({ok, 2 * ?PRICE}, TopUp(maps:get(<<"priv-wallet">>, Opts), address(A))),
    ?assertEqual({ok, true}, write(write_req(A, new_id()), Opts)),
    Token = token(Opts),
    ?assertMatch(#{ <<"balances">> := #{ Token := #{ <<"credited">> := 100, <<"balance">> := 50 } } },
        account_json(Opts, A)),
    ?assertEqual({ok, 2 * ?PRICE}, TopUp(maps:get(<<"priv-wallet">>, Opts), <<"pool">>)),
    {ok, #{ <<"body">> := PoolJSON }} = pool(#{}, #{}, Opts),
    ?assertMatch(#{ <<"pool">> := #{ Token := #{ <<"balance">> := 100 } } }, hb_json:decode(PoolJSON)).

%% @doc Charges survive a restart: rows are written behind within a second
%% and read back when the instance starts again.
durability_test() ->
    Opts = test_opts(#{}),
    A = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(A), 10 * ?PRICE), #{ token(Opts) => 1000 }),
    [{ok, true} = write(write_req(A, new_id()), Opts) || _ <- lists:seq(1, 3)],
    New = ar_wallet:new(),
    {ok, true} = write(write_req(New, new_id()), Opts),
    % The write-behind timer, not an explicit flush.
    timer:sleep(1500),
    ok = lib_gas_ledger:stop(Opts),
    ?assertEqual(undefined, persistent_term:get({gas_ledger, lib_gas_ledger_name(Opts)}, undefined)),
    % Only balances, spending, matches and welcome grants reach the store:
    % no IP or hourly rows, which would grow forever.
    Prefix = <<"gas-ledger/", (hb_util:encode(lib_gas_ledger_name(Opts)))/binary, "/r">>,
    {ok, Stored} = hb_store:list(hb_opts:get(store, no_store, Opts), Prefix, Opts),
    StoredTags = lists:usort([element(2, binary_to_term(hb_util:decode(K))) || K <- Stored]),
    ?assert(lists:member(spent, StoredTags)),
    ?assert(lists:member(welcome, StoredTags)),
    ?assertEqual([], StoredTags -- [spent, welcome, welcome_granted, pool, issued_total]),
    ?assertEqual(3 * ?PRICE, spent(Opts, A)),
    ?assertMatch(#{ <<"welcome">> := #{ <<"granted">> := 3, <<"left">> := 2 } },
        account_json(Opts, New)),
    [{ok, true} = write(write_req(A, new_id()), Opts) || _ <- lists:seq(1, 7)],
    ?assertMatch({error, _}, write(write_req(A, new_id()), Opts)),
    ok = lib_gas_ledger:flush(instance(Opts)),
    ok = lib_gas_ledger:stop(Opts),
    ?assertEqual(10 * ?PRICE, spent(Opts, A)).

lib_gas_ledger_name(Opts) -> hb_util:bin(hb_opts:get(gas_node_name, <<"node">>, Opts)).

%% @doc Many processes charging one account never spend more than it has.
concurrent_charges_never_overspend_test_() ->
    {timeout, 60, fun() ->
        Opts = test_opts(#{}),
        A = ar_wallet:new(),
        set_desk(Opts, deposit(Opts, address(A), 1000 * ?PRICE), #{}),
        Reqs = [write_req(A, new_id()) || _ <- lists:seq(1, 20)],
        Parent = self(),
        Pids =
            [
                spawn(fun() ->
                    Ok =
                        try length([ok || _ <- lists:seq(1, 10), R <- Reqs,
                            {ok, true} == node_charge_pay(R, Opts)])
                        catch C:E -> {C, E}
                        end,
                    Parent ! {done, self(), Ok}
                end)
            ||
                _ <- lists:seq(1, 16)
            ],
        Total = lists:sum([receive {done, P, N} -> N after 50000 -> timeout end || P <- Pids]),
        ?assertEqual(1000, Total),
        ?assertEqual(1000 * ?PRICE, spent(Opts, A))
    end}.

%% A charge without p4's signature: the ledger's own debit path.
node_charge_pay(Request, Opts) ->
    I = instance(Opts),
    {_, Quote} = price_request(I, Request, Opts),
    Ctx = context(I, real, Quote#{ payers => payers(Request, Opts) }, Request, Opts),
    case pay(Ctx, ?PRICE) of
        {ok, _} -> {ok, true};
        Refused -> Refused
    end.

%% @doc The `on/schedule' hook charges a delivered message to the owner of the
%% process that sent it, once per message ID; HTTP messages and exempt
%% processes pass; the node's own messages are free.
schedule_hook_test() ->
    Opts = test_opts(#{}),
    Owner = ar_wallet:new(),
    Proc = hb_message:commit(#{ <<"type">> => <<"Process">>, <<"x">> => new_id() },
        #{ <<"priv-wallet">> => Owner }),
    {ok, _} = hb_cache:write(Proc, Opts),
    ProcID = hb_message:id(Proc, all, Opts),
    set_desk(Opts, deposit(Opts, address(Owner), ?PRICE), #{}),
    Target = new_id(),
    Hook =
        fun(Source, Msg, Extra) ->
            schedule(#{},
                maps:merge(
                    #{ <<"source">> => Source, <<"body">> => Msg, <<"process">> => Target,
                        <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } },
                    Extra),
                (maps:remove(<<"priv-wallet">>, Opts))#{
                    <<"committer">> => hb_opts:committer(Opts) })
        end,
    NodeMsg = fun() -> hb_message:commit(#{ <<"target">> => Target, <<"n">> => new_id() }, Opts) end,
    M1 = NodeMsg(),
    From = #{ <<"from-process">> => ProcID },
    ?assertMatch({ok, _}, Hook(<<"delivery">>, M1, From)),
    ?assertEqual(?PRICE, spent(Opts, Owner)),
    % The same message again (a retry, or a duplicate) is not charged again.
    ?assertMatch({ok, _}, Hook(<<"delivery">>, M1, From)),
    ?assertEqual(?PRICE, spent(Opts, Owner)),
    % The owner has nothing left: refused with 402, and charged when retried
    % after a top-up.
    M2 = NodeMsg(),
    ?assertMatch({error, #{ <<"status">> := 402 }}, Hook(<<"delivery">>, M2, From)),
    set_desk(Opts, deposit(Opts, address(Owner), 2 * ?PRICE), #{}),
    ?assertMatch({ok, _}, Hook(<<"delivery">>, M2, From)),
    ?assertEqual(2 * ?PRICE, spent(Opts, Owner)),
    % The node's own messages are free, from HTTP or not; a local message is
    % charged to its signer.
    ?assertMatch({ok, _}, Hook(<<"http">>, NodeMsg(), #{})),
    ?assertMatch({ok, _}, Hook(<<"local">>, NodeMsg(), #{})),
    ?assertEqual(2 * ?PRICE, spent(Opts, Owner)),
    Signer = ar_wallet:new(),
    set_desk(Opts, maps:merge(deposit(Opts, address(Owner), 2 * ?PRICE),
        deposit(Opts, address(Signer), ?PRICE)), #{}),
    Local = hb_message:commit(#{ <<"target">> => Target, <<"n">> => new_id() },
        #{ <<"priv-wallet">> => Signer }),
    ?assertMatch({ok, _}, Hook(<<"local">>, Local, #{})),
    ?assertEqual(?PRICE, spent(Opts, Signer)),
    % An exempt process's deliveries are free.
    Exempt = Opts#{ <<"gas-exempt-processes">> => [ProcID] },
    ?assertMatch({error, _}, Hook(<<"delivery">>, NodeMsg(), From)),
    ?assertMatch({ok, _},
        schedule(#{}, #{ <<"source">> => <<"delivery">>, <<"body">> => NodeMsg(),
            <<"process">> => Target, <<"from-process">> => ProcID,
            <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } }, Exempt)),
    % Only the kernel may call it, and a crash allows.
    ?assertMatch({error, #{ <<"status">> := 401 }},
        schedule(#{}, #{ <<"source">> => <<"delivery">>, <<"body">> => M1 }, Opts)),
    ?assertMatch({ok, _},
        schedule(#{}, #{ <<"source">> => <<"delivery">>, <<"body">> => #{ <<"commitments">> => bad },
            <<"from-process">> => ProcID, <<"process">> => Target,
            <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } }, Opts)).

%% @doc The read endpoints over HTTP, and an ANS-104 item POSTed to a
%% process's schedule: charged once at assignment, a replay is a free 409,
%% and an unfunded wallet gets p4's 402 (`status', `price', `balance').
ans104_through_p4_test_() ->
    {timeout, 120, fun ans104_through_p4/0}.
ans104_through_p4() ->
    Processor =
        #{
            <<"device">> => <<"p4@1.0">>,
            <<"pricing-device">> => <<"gas-ledger@1.0">>,
            <<"ledger-device">> => <<"gas-ledger@1.0">>
        },
    Base = test_opts(#{}),
    Host = maps:get(<<"priv-wallet">>, Base),
    Opts =
        Base#{
            <<"gas-exempt-signers">> => [address(Host)],
            <<"p4-non-chargable-routes">> =>
                [
                    #{ <<"template">> => <<"^/~gas-ledger@1\\.0/(account|pool|top|prices)">> },
                    #{ <<"template">> => <<"^/~meta@1\\.0">> }
                ],
            % Writes are charged by the `on/schedule' hook when they are
            % assigned; p4 prices reads.
            <<"on">> => #{
                <<"request">> => Processor,
                <<"response">> => Processor,
                <<"schedule">> => #{ <<"device">> => <<"gas-ledger@1.0">> }
            }
        },
    Node = hb_http_server:start_node(Opts),
    Player = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(Player), 3 * ?PRICE), #{}),
    % The operator spawns a process; exempt, so free.
    PMsg = hb_message:commit(
        #{
            <<"device">> => <<"scheduler@1.0">>,
            <<"type">> => <<"Process">>,
            <<"scheduler-location">> => address(Host),
            <<"test-random-seed">> => rand:uniform(1000000)
        },
        Opts
    ),
    {ok, _} = hb_http:post(Node,
        hb_message:commit(#{ <<"path">> => <<"/~scheduler@1.0/schedule">>,
            <<"method">> => <<"POST">>, <<"body">> => PMsg }, Opts), #{}),
    PID = hb_util:human_id(hb_message:id(PMsg, all, Opts)),
    Item = hb_message:commit(
        #{ <<"target">> => PID, <<"action">> => <<"Ping">>, <<"data">> => <<"hi">> },
        #{ <<"priv-wallet">> => Player },
        <<"ans104@1.0">>
    ),
    Post =
        fun(Msg) ->
            hb_http:post(Node,
                Msg#{ <<"path">> => <<"/", PID/binary, "~process@1.0/schedule">> },
                #{ <<"http-codec">> => <<"ans104@1.0">> })
        end,
    ?assertMatch({ok, _}, Post(Item)),
    ?assertEqual(?PRICE, spent(Opts, Player)),
    {Status, Dup} = Post(Item),
    ?event(debug_gas, {replay, Status, Dup}),
    ?assertNotEqual(ok, Status),
    ?assertEqual(?PRICE, spent(Opts, Player)),
    Broke = ar_wallet:new(),
    {error, Refused} =
        Post(hb_message:commit(#{ <<"target">> => PID, <<"data">> => <<"x">> },
            #{ <<"priv-wallet">> => Broke }, <<"ans104@1.0">>)),
    ?assertMatch(#{ <<"status">> := 402 }, Refused),
    ?assertEqual(?PRICE, hb_util:int(hb_ao:get(<<"price">>, Refused, #{}))),
    ?assertEqual(0, hb_util:int(hb_ao:get(<<"balance">>, Refused, #{}))),
    % A charge sent over HTTP cannot claim to be the kernel, unsigned or
    % signed by a user.
    CraftedCharge =
        #{ <<"quantity">> => 1, <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } },
    ?assertMatch({error, _},
        hb_http:post(Node, <<"/~gas-ledger@1.0/charge">>, CraftedCharge, #{})),
    ?assertMatch({error, _},
        hb_http:post(Node, <<"/~gas-ledger@1.0/charge">>,
            hb_message:commit(CraftedCharge, #{ <<"priv-wallet">> => Player }), #{})),
    ?assertEqual(?PRICE, spent(Opts, Player)),
    % The read endpoints are free and give JSON.
    GetJSON =
        fun(Path) ->
            {ok, Res} = hb_http:get(Node, Path, #{}),
            hb_json:decode(hb_ao:get(<<"body">>, Res, #{}))
        end,
    Acct = GetJSON(<<"/~gas-ledger@1.0/account?account=", (address(Player))/binary>>),
    ?assertMatch(#{ <<"mode">> := <<"enforce">>, <<"today">> := #{ <<"writes">> := 1 } }, Acct),
    ?assertMatch(#{ <<"mode">> := <<"enforce">> }, GetJSON(<<"/~gas-ledger@1.0/pool">>)),
    ?assertMatch([#{ <<"writes-24h">> := 1 } | _], GetJSON(<<"/~gas-ledger@1.0/top?n=5">>)),
    ?assertMatch(#{ <<"prices">> := #{ <<"version">> := 1 } }, GetJSON(<<"/~gas-ledger@1.0/prices">>)),
    % The on/schedule hook, after a restart has emptied its in-memory record
    % of delivered messages: a delivery the scheduler has already assigned
    % (it will answer 409) is not charged again; a new one is.
    ok = lib_gas_ledger:flush(instance(Opts)),
    ok = lib_gas_ledger:stop(Opts),
    Owned = hb_message:commit(#{ <<"type">> => <<"Process">>, <<"x">> => new_id() },
        #{ <<"priv-wallet">> => Player }),
    {ok, _} = hb_cache:write(Owned, Opts),
    Deliver =
        fun(Msg) ->
            schedule(#{},
                #{ <<"source">> => <<"delivery">>, <<"body">> => Msg, <<"process">> => PID,
                    <<"from-process">> => hb_message:id(Owned, all, Opts),
                    <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } },
                Opts)
        end,
    ?assertMatch({ok, _}, Deliver(Item)),
    ?assertEqual(?PRICE, spent(Opts, Player)),
    ?assertMatch({ok, _}, Deliver(hb_message:commit(#{ <<"target">> => PID, <<"data">> => <<"2">> },
        #{ <<"priv-wallet">> => Player }, <<"ans104@1.0">>))),
    ?assertEqual(2 * ?PRICE, spent(Opts, Player)).

%% @doc Charges per second: one hot account from many processes, and many
%% accounts; and the cost of p4's node signature on each charge.
throughput_benchmark_test_() ->
    {timeout, 300, fun throughput_benchmark/0}.
throughput_benchmark() ->
    Opts = test_opts(#{}),
    Procs = erlang:system_info(schedulers_online),
    PerProc = 20000,
    Wallets = [ar_wallet:new() || _ <- lists:seq(1, 8)],
    Many = [<<"acct-", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 10000)],
    Hot = address(hd(Wallets)),
    Accounts =
        maps:from_list(
            [{A, #{ <<"d">> => #{ token(Opts) => 1 bsl 50 } }} || A <- [Hot | Many]]
        ),
    set_desk(Opts, Accounts, #{}),
    I = instance(Opts),
    Req = write_req(hd(Wallets), new_id()),
    Price = ?PRICE,
    {_, Quote} = price_request(I, Req, Opts),
    Ctx0 = context(I, real, Quote#{ payers => payers(Req, Opts) }, Req, Opts),
    Run =
        fun(CtxFun) ->
            Parent = self(),
            T0 = erlang:monotonic_time(microsecond),
            Pids =
                [spawn(fun() ->
                    Res =
                        try [ {ok, _} = pay(CtxFun(N), Price) || N <- lists:seq(1, PerProc) ], ok
                        catch C:E -> {C, E}
                        end,
                    Parent ! {done, self(), Res}
                end) || _ <- lists:seq(1, Procs)],
            [ok = receive {done, P, R} -> R after 120000 -> timeout end || P <- Pids],
            Procs * PerProc * 1000000 div max(1, erlang:monotonic_time(microsecond) - T0)
        end,
    HotRate = Run(fun(_) -> Ctx0 end),
    ManyT = list_to_tuple([key(A) || A <- Many]),
    SpreadRate =
        Run(fun(N) ->
            A = element(1 + (N * 7919 + erlang:phash2(self())) rem 10000, ManyT),
            Ctx0#{ account => A, display => A }
        end),
    % The whole `charge' key on one process: verify p4's node signature, find
    % the payer (its signature is verified once per request), debit.
    Charges = [hb_message:commit(#{ <<"path">> => <<"charge">>, <<"quantity">> => Price,
        <<"request">> => write_req(hd(Wallets), new_id()) }, Opts) || _ <- lists:seq(1, 200)],
    T1 = erlang:monotonic_time(microsecond),
    [{ok, true} = charge(#{}, C, Opts) || C <- Charges],
    ChargeKeyRate = 200 * 1000000 div (erlang:monotonic_time(microsecond) - T1),
    Kernels = [write_req(hd(Wallets), new_id()) || _ <- lists:seq(1, 2000)],
    T3 = erlang:monotonic_time(microsecond),
    [{ok, true} = kernel_charge(K, Price, Opts) || K <- Kernels],
    KernelRate = 2000 * 1000000 div (erlang:monotonic_time(microsecond) - T3),
    T2 = erlang:monotonic_time(microsecond),
    [hb_message:commit(#{ <<"path">> => <<"charge">>, <<"quantity">> => Price,
        <<"request">> => Req }, Opts) || _ <- lists:seq(1, 200)],
    SignRate = 200 * 1000000 div (erlang:monotonic_time(microsecond) - T2),
    io:format(user,
        "~ngas-ledger benchmark (~p schedulers): hot account ~p charges/s; "
        "10,000 accounts ~p charges/s; charge key as the kernel (one process, incl. "
        "payer signature verify) ~p/s; node-signed charge key (one process) ~p/s; "
        "p4's node signature on a charge (one process) ~p/s~n",
        [Procs, HotRate, SpreadRate, KernelRate, ChargeKeyRate, SignRate]),
    ?assertEqual(Procs * PerProc * Price + 2200 * Price, spent(Opts, hd(Wallets))),
    ?assert(HotRate > 1000).


%%% Regression tests for the audit of 2026-12-02. Each one is an attack that
%%% used to be free and now pays or is refused.

%% A process definition signed by `Wallets', in the cache, and its ID.
owned_process(Wallets, Opts) ->
    Proc =
        lists:foldl(
            fun(W, M) -> hb_message:commit(M, #{ <<"priv-wallet">> => W }) end,
            #{ <<"type">> => <<"Process">>, <<"x">> => new_id() },
            Wallets
        ),
    {ok, _} = hb_cache:write(Proc, Opts),
    hb_util:human_id(hb_message:id(Proc, all, Opts)).

%% The hook, as the scheduler calls it, for a message from `Source'.
hook(Source, Msg, Process, Extra, Opts) ->
    schedule(#{},
        maps:merge(
            #{ <<"source">> => Source, <<"body">> => Msg, <<"process">> => Process,
                <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } },
            Extra),
        Opts).

%% @doc (1) The scheduler assigns the `subject' of a request, and puts a
%% message on the process its own `target' names, whatever the request around
%% it says. An unsigned request dressed as a free top-up, carrying a signed
%% message to another process as its `subject', paid nothing. Now p4 prices
%% no write, and the hook charges the message the scheduler assigns, to its
%% signer, on the process it is assigned to.
assigned_subject_is_charged_test_() ->
    {timeout, 60, fun assigned_subject_is_charged/0}.
assigned_subject_is_charged() ->
    Opts0 = test_opts(#{}),
    Host = maps:get(<<"priv-wallet">>, Opts0),
    Opts =
        Opts0#{
            <<"on">> => #{ <<"schedule">> => #{ <<"device">> => <<"gas-ledger@1.0">> } },
            <<"gas-exempt-signers">> => [address(Host)]
        },
    Token = token(Opts),
    Payer = ar_wallet:new(),
    Broke = ar_wallet:new(),
    Game = hb_message:commit(
        #{
            <<"device">> => <<"scheduler@1.0">>,
            <<"type">> => <<"Process">>,
            <<"scheduler-location">> => address(Host),
            <<"test-random-seed">> => rand:uniform(1000000)
        },
        Opts
    ),
    GameID = hb_util:human_id(hb_message:id(Game, all, Opts)),
    set_desk(Opts, deposit(Opts, address(Payer), 10 * ?PRICE), #{},
        #{ <<"processes">> => #{ GameID => 20000 } }),
    Schedule =
        fun(Req) ->
            hb_ao:resolve(Game,
                Req#{ <<"path">> => <<"schedule">>, <<"method">> => <<"POST">>,
                    <<"priv">> => #{ <<"http-request">> => #{}, <<"ip">> => <<"10.9.9.9">> } },
                Opts)
        end,
    % The spawn is the node's own, so exempt.
    {ok, _} = Schedule(#{ <<"body">> => Game }),
    Inner =
        fun(Wallet) ->
            hb_message:commit(#{ <<"target">> => GameID, <<"action">> => <<"Ping">>,
                <<"n">> => new_id() }, #{ <<"priv-wallet">> => Wallet })
        end,
    Dressed =
        fun(Wallet) ->
            #{
                <<"subject">> => <<"inner">>,
                <<"inner">> => Inner(Wallet),
                <<"action">> => <<"Transfer">>,
                <<"recipient">> => desk_id(Opts),
                <<"quantity">> => <<"1000000">>,
                <<"target">> => Token
            }
        end,
    % p4 prices the dressed request at nothing: it is a write.
    ?assertEqual({ok, 0},
        estimate(#{}, #{ <<"request">> =>
            (Dressed(Broke))#{ <<"path">> => <<"/", Token/binary, "~process@1.0/schedule">>,
                <<"method">> => <<"POST">> } }, Opts)),
    % The scheduler assigns the inner message, to the game, and charges its
    % signer the game's price: a broke signer is refused.
    ?assertMatch({error, #{ <<"status">> := 402, <<"price">> := 100 }}, Schedule(Dressed(Broke))),
    {ok, _} = Schedule(Dressed(Payer)),
    ?assertEqual(2 * ?PRICE, spent(Opts, Payer)),
    % The same assignment again is refused by the scheduler, and not charged.
    Same = Dressed(Payer),
    {ok, _} = Schedule(Same),
    ?assertNotMatch({ok, _}, Schedule(Same)),
    ?assertEqual(4 * ?PRICE, spent(Opts, Payer)).

%% @doc (2) A process whose definition has no single signer had no owner to
%% charge, so its deliveries were free. Now a delivery nobody can be named
%% for is refused, and so is a spawn that would make such a process.
unattributed_is_refused_test() ->
    Opts = test_opts(#{}),
    A = ar_wallet:new(),
    B = ar_wallet:new(),
    set_desk(Opts,
        maps:merge(deposit(Opts, address(A), 2000000), deposit(Opts, address(B), 2000000)), #{}),
    Twice = owned_process([A, B], Opts),
    Once = owned_process([A], Opts),
    Msg = fun() -> hb_message:commit(#{ <<"n">> => new_id() }, Opts) end,
    Deliver = fun(From, O) -> hook(<<"delivery">>, Msg(), new_id(), #{ <<"from-process">> => From }, O) end,
    ?assertMatch({error, #{ <<"status">> := 402 }}, Deliver(Twice, Opts)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, Deliver(new_id(), Opts)),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        hook(<<"delivery">>, Msg(), new_id(), #{}, Opts)),
    ?assertMatch({ok, _}, Deliver(Once, Opts)),
    ?assertEqual(?PRICE, spent(Opts, A)),
    % An exempt process may have any definition.
    ?assertMatch({ok, _}, Deliver(Twice, Opts#{ <<"gas-exempt-processes">> => [Twice] })),
    % Spawns: two signers are refused, one is charged the spawn class.
    Spawn =
        fun(Wallets, O) ->
            Proc =
                lists:foldl(
                    fun(W, M) -> hb_message:commit(M, #{ <<"priv-wallet">> => W }) end,
                    #{ <<"type">> => <<"Process">>, <<"x">> => new_id() },
                    Wallets
                ),
            hook(<<"http">>, Proc, hb_util:human_id(hb_message:id(Proc, all, O)), #{}, O)
        end,
    ?assertMatch({error, #{ <<"status">> := 402 }}, Spawn([A, B], Opts)),
    ?assertMatch({ok, _}, Spawn([B], Opts)),
    ?assertEqual(1000000, spent(Opts, B)),
    % Shadow counts the same refusals and allows them.
    Shadow = Opts#{ <<"gas-mode">> => <<"shadow">> },
    ?assertMatch({ok, _}, Deliver(Twice, Shadow)),
    ?assertMatch({ok, _}, Spawn([A, B], Shadow)).

%% @doc (3) Shadow must never change a response: p4 refused a request with
%% several signers (422), and a charge with no single signer replaced the
%% response with a 400. Now shadow estimates 0, so p4 asks nothing, and a
%% charge or a crash in shadow only counts.
shadow_never_refuses_test() ->
    Opts = test_opts(#{ <<"gas-mode">> => <<"shadow">> }),
    set_desk(Opts, #{}, #{}),
    Two =
        hb_message:commit(
            hb_message:commit(#{ <<"path">> => <<"/x~process@1.0/compute">>, <<"method">> => <<"POST">> },
                #{ <<"priv-wallet">> => ar_wallet:new() }),
            #{ <<"priv-wallet">> => ar_wallet:new() }),
    ?assertEqual(2, length(payers(Two, Opts))),
    ?assertEqual({ok, 0}, estimate(#{}, #{ <<"request">> => Two }, Opts)),
    ?assertEqual({ok, true}, kernel_charge(Two, 1, Opts)),
    ?assertEqual({ok, true}, kernel_charge(#{ <<"path">> => <<"/x">> }, 1, Opts)),
    ?assertEqual({ok, true}, balance(#{}, #{ <<"target">> => <<"x">>, <<"request">> => bad }, Opts)),
    % The same in enforce: p4's 422, and the ledger's refusal.
    Enforce = Opts#{ <<"gas-mode">> => <<"enforce">> },
    ?assertEqual({ok, 1}, estimate(#{}, #{ <<"request">> => Two }, Enforce)),
    ?assertMatch({error, #{ <<"status">> := 400 }}, kernel_charge(Two, 1, Enforce)).

%% @doc (4) A tag was read through the first key that matched it once `-' and
%% `_' were removed, so `a-ction: Transfer' beside `action: Ping' was a
%% Transfer to the free rule (and a `Join' to the welcome grant). Two keys
%% that match make the tag ambiguous: no rule applies, and it is a write.
ambiguous_tags_match_no_rule_test() ->
    Opts = test_opts(#{}),
    Token = token(Opts),
    Game = new_id(),
    Rich = ar_wallet:new(),
    set_desk(Opts, #{}, #{ Token => 100000 },
        #{ <<"welcome">> =>
            #{ <<"writes">> => 3, <<"per-ip-day">> => 10, <<"per-v6-48-day">> => 10,
                <<"per-node-hour">> => 300,
                <<"needs-key">> =>
                    #{ <<"processes">> => [Game], <<"key">> => <<"player-{address}">>,
                        <<"actions">> => [<<"Join">>] } } }),
    publish_balance(Opts, Token, Rich, 1000000),
    TopUp =
        fun(Tags) ->
            write_req(Rich, Token,
                maps:merge(#{ <<"recipient">> => desk_id(Opts), <<"quantity">> => <<"1000">> }, Tags))
        end,
    ?assertEqual(<<"Transfer">>, tag(<<"action">>, #{ <<"Action">> => <<"Transfer">> }, #{})),
    ?assertEqual(ambiguous,
        tag(<<"action">>, #{ <<"a-ction">> => <<"Transfer">>, <<"action">> => <<"Ping">> }, #{})),
    % Unambiguous: free.
    ?assertEqual({ok, true}, write(TopUp(#{ <<"action">> => <<"Transfer">> }), Opts)),
    % Ambiguous: a plain write, which this wallet (no gas, no welcome, as the
    % game does not know it) cannot pay.
    ?assertMatch({error, #{ <<"status">> := 402 }},
        write(TopUp(#{ <<"a-ction">> => <<"Transfer">>, <<"action">> => <<"Ping">> }), Opts)),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        write(write_req(ar_wallet:new(), Game,
            #{ <<"a-ction">> => <<"Join">>, <<"action">> => <<"Ping">> }), Opts)),
    ?assertEqual({ok, true},
        write(write_req(ar_wallet:new(), Game, #{ <<"action">> => <<"Join">> }), Opts)),
    ?assertEqual(0, spent(Opts, Rich)).

%% Publish a token's state with `balance-<address>' for one wallet.
publish_balance(Opts, Token, Wallet, Amount) ->
    {ok, _} =
        lib_process_cache:write(Token, erlang:unique_integer([positive, monotonic]),
            #{ <<"balance-", (address(Wallet))/binary>> => integer_to_binary(Amount) }, Opts),
    ok.

%% @doc (5) The `free' rule let any wallet send the token's `Transfer' to the
%% desk for nothing, so a wallet holding nothing could spam the lane free. A
%% free message must move money: its `Quantity' covers at least what it would
%% have cost (and the rule's `min-quantity'), and the sender's published
%% balance covers it after the free transfers of the last two minutes.
free_rule_needs_funds_test() ->
    Opts = test_opts(#{}),
    Token = token(Opts),
    set_desk(Opts, #{}, #{},
        #{ <<"free">> =>
            [#{ <<"process">> => Token, <<"action">> => <<"Transfer">>,
                <<"recipient">> => desk_id(Opts), <<"min-quantity">> => 100 }] }),
    TopUp =
        fun(Wallet, Q) ->
            write(write_req(Wallet, Token, #{ <<"action">> => <<"Transfer">>,
                <<"recipient">> => desk_id(Opts), <<"quantity">> => integer_to_binary(Q) }), Opts)
        end,
    Broke = ar_wallet:new(),
    ?assertMatch({error, #{ <<"status">> := 402 }}, TopUp(Broke, 1000)),
    Rich = ar_wallet:new(),
    publish_balance(Opts, Token, Rich, 1000),
    % Below the rule's minimum, and below the price: not free.
    ?assertMatch({error, #{ <<"status">> := 402 }}, TopUp(Rich, 99)),
    ?assertEqual({ok, true}, TopUp(Rich, 600)),
    ?assertEqual({ok, true}, TopUp(Rich, 400)),
    % A token that folds balances into `balances-<n>' buckets (PUSD): the
    % fixed 256 when it publishes no geometry, else its linear hash.
    Folded = ar_wallet:new(),
    FoldedAddr = address(Folded),
    Fixed = lists:sum(binary_to_list(binary:part(FoldedAddr, 0, 4))) rem 256,
    {ok, _} =
        lib_process_cache:write(Token, erlang:unique_integer([positive, monotonic]),
            #{ <<"balances-", (integer_to_binary(Fixed))/binary>> =>
                hb_json:encode(#{ FoldedAddr => <<"300">> }) }, Opts),
    ?assertEqual({ok, true}, TopUp(Folded, 300)),
    Hashed = ar_wallet:new(),
    HashedAddr = address(Hashed),
    H = lists:foldl(fun(C, Acc) -> (Acc * 31 + C) rem 1000000007 end, 0, binary_to_list(HashedAddr)),
    {ok, _} =
        lib_process_cache:write(Token, erlang:unique_integer([positive, monotonic]),
            #{ <<"buckets">> => hb_json:encode(#{ <<"balances-">> =>
                    #{ <<"n0">> => 4, <<"level">> => 1, <<"split">> => 0 } }),
               <<"balances-", (integer_to_binary(H rem 8))/binary>> =>
                    hb_json:encode(#{ HashedAddr => <<"300">> }) }, Opts),
    ?assertEqual({ok, true}, TopUp(Hashed, 300)),
    % The balance is spoken for until the token has moved it.
    ?assertMatch({error, #{ <<"status">> := 402 }}, TopUp(Rich, 100)),
    % A delivery from a process is free when the process can fund it.
    Owner = ar_wallet:new(),
    Proc = owned_process([Owner], Opts),
    {ok, _} =
        lib_process_cache:write(Token, erlang:unique_integer([positive, monotonic]),
            #{ <<"balance-", Proc/binary>> => <<"500">> }, Opts),
    Transfer = hb_message:commit(#{ <<"action">> => <<"Transfer">>,
        <<"recipient">> => desk_id(Opts), <<"quantity">> => <<"500">>, <<"n">> => new_id() }, Opts),
    ?assertMatch({ok, _}, hook(<<"delivery">>, Transfer, Token, #{ <<"from-process">> => Proc }, Opts)),
    ?assertEqual(0, spent(Opts, Owner)).

%% @doc (6) Nothing the device remembers grows without bound: cache entries
%% expire and are pruned, payers are not remembered in the caller's process,
%% `/top' reuses its answer, and `/account' reads only its own rows.
memory_is_bounded_test() ->
    Opts = test_opts(#{}),
    I = instance(Opts),
    A = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(A), 100 * ?PRICE), #{}),
    [payers(write_req(A, new_id()), Opts) || _ <- lists:seq(1, 5)],
    ?assertEqual([], [K || {K = {gas_ledger_payers, _}, _} <- erlang:get()]),
    ok = lib_gas_ledger:cache_put(I, short, 1, 1),
    ?assert(lib_gas_ledger:cache_insert_new(I, gone, 1, 1)),
    timer:sleep(5),
    ?assertEqual(not_found, lib_gas_ledger:cache_get(I, short)),
    % An expired entry is as good as absent.
    ?assert(lib_gas_ledger:cache_insert_new(I, gone, 2, 60000)),
    ok = lib_gas_ledger:cache_put(I, short, 1, 1),
    timer:sleep(5),
    ok = lib_gas_ledger:tick(I),
    #{ cache := Cache } = I,
    ?assertEqual([], ets:lookup(Cache, short)),
    % Every entry the device keeps has an expiry, or is one of a fixed few.
    {ok, true} = write(write_req(A, new_id()), Opts),
    Forever = [K || {K, _, infinity} <- ets:tab2list(Cache)],
    ?assertEqual([], Forever -- [metrics, top, desk_warned]),
    {ok, #{ <<"body">> := Top1 }} = top(#{}, #{}, Opts),
    {ok, true} = write(write_req(ar_wallet:new(), new_id()), Opts#{ <<"gas-mode">> => <<"shadow">> }),
    {ok, true} = write(write_req(A, new_id()), Opts),
    {ok, #{ <<"body">> := Top2 }} = top(#{}, #{}, Opts),
    ?assertEqual(Top1, Top2),
    ?assertMatch(#{ <<"today">> := #{ <<"writes">> := 2 } }, account_json(Opts, A)).

%% @doc (8) Until the desk has been read everything is free, and the refresh
%% age counts from the instance's start; it is said once, as a warning.
unread_desk_is_visible_test() ->
    Opts = test_opts(#{ <<"gas-desk">> => new_id() }),
    I = instance(Opts),
    timer:sleep(20),
    ok = lib_gas_ledger:tick(I),
    ?assertEqual({ok, true}, lib_gas_ledger:cache_get(I, desk_warned)),
    ?assert(refresh_age(I) >= 0.02),
    set_desk(Opts, #{}, #{}),
    ?assert(refresh_age(I) < 5).

%% @doc A desk that publishes its accounts in `accounts-<n>' buckets is read
%% whole, ahead of any `accounts' key it still has; and while a bucket is
%% missing the read is refused, so the last index stands rather than the
%% bucket's accounts reading as no deposits.
desk_buckets_test() ->
    Opts = test_opts(#{}),
    I = instance(Opts),
    A = ar_wallet:new(),
    G = ar_wallet:new(),
    Many =
        maps:from_list(
            [
                {<<"acct-", (integer_to_binary(N))/binary>>, #{ <<"d">> => #{ token(Opts) => 1 } }}
            ||
                N <- lists:seq(1, 500)
            ]
        ),
    Accounts =
        maps:merge(
            Many,
            maps:merge(
                deposit(Opts, address(A), 2 * ?PRICE),
                #{
                    address(G) =>
                        #{
                            <<"d">> => #{ token(Opts) => 1000 },
                            <<"g">> => #{ address(A) => [?PRICE, 0, null, 2] }
                        }
                }
            )
        ),
    Stale = #{ <<"accounts">> => hb_json:encode(deposit(Opts, address(A), 1)) },
    ok = set_desk_buckets(Opts, Accounts, 64, none, Stale),
    Dep = fun(W) -> lib_gas_ledger:desk_get(I, {dep, key(address(W)), key(token(Opts))}, 0) end,
    ?assertEqual(502, length(lib_gas_ledger:desk_get(I, depositors, []))),
    ?assertEqual(2 * ?PRICE, Dep(A)),
    Write = fun() -> write(write_req(A, new_id()), Opts) end,
    ?assertEqual({ok, true}, Write()),
    ?assertEqual({ok, true}, Write()),
    ?assertEqual({ok, true}, Write()),
    ?assertEqual(2 * ?PRICE, spent(Opts, A)),
    ?assertEqual(?PRICE, spent(Opts, G)),
    Slot = lib_gas_ledger:desk_get(I, slot, undefined),
    Bigger = maps:merge(Accounts, deposit(Opts, address(A), 10 * ?PRICE)),
    ok = set_desk_buckets(Opts, Bigger, 64, erlang:phash2(address(A), 64), #{}),
    ?assertEqual(Slot, lib_gas_ledger:desk_get(I, slot, undefined)),
    ?assertEqual(2 * ?PRICE, Dep(A)),
    ?assertEqual(502, length(lib_gas_ledger:desk_get(I, depositors, []))),
    ok = set_desk_buckets(Opts, Bigger, 64, none, #{}),
    ?assertEqual(10 * ?PRICE, Dep(A)),
    % Neither buckets in `deskinfo' nor an `accounts' key: refused the same way.
    ok = set_desk_buckets(Opts, #{}, 64, none, #{ <<"deskinfo">> => hb_json:encode(#{}) }),
    ?assertEqual(10 * ?PRICE, Dep(A)).

%% @doc (9) A delivery that leaves for another node is charged here, to its
%% sender's owner, once: a copy re-signed for a redirect is the same
%% delivery, as it has the same origin.
departing_delivery_is_charged_once_test() ->
    Opts = test_opts(#{}),
    Owner = ar_wallet:new(),
    Proc = owned_process([Owner], Opts),
    set_desk(Opts, deposit(Opts, address(Owner), 3 * ?PRICE), #{}),
    Target = new_id(),
    Out =
        fun(Slot) ->
            hb_message:commit(#{ <<"from-process">> => Proc, <<"from-slot">> => Slot,
                <<"from-outbox-key">> => <<"1">>, <<"n">> => new_id() }, Opts)
        end,
    Leave = fun(Msg) -> hook(<<"delivery">>, Msg, Target,
        #{ <<"from-process">> => Proc, <<"remote">> => true }, Opts) end,
    ?assertMatch({ok, _}, Leave(Out(1))),
    ?assertMatch({ok, _}, Leave(Out(1))),
    ?assertEqual(?PRICE, spent(Opts, Owner)),
    ?assertMatch({ok, _}, Leave(Out(2))),
    ?assertMatch({ok, _}, Leave(Out(3))),
    ?assertMatch({error, #{ <<"status">> := 402 }}, Leave(Out(4))),
    ?assertEqual(3 * ?PRICE, spent(Opts, Owner)).

%% @doc A launchpad in `gas_exempt_spawners' exempts the deliveries of every
%% process its computed registry lists (Yap's `daos-<n>', Rugless's
%% `launches-<n>' with each launch's pair), as the node's view of the
%% launchpad holds it, with no config change per launch. A process that only
%% claims a launchpad, in its definition or in a message, is not listed and
%% pays as before; so is one an unlisted launchpad lists. Users who message an
%% exempt process still pay. The index survives a restart.
launchpad_spawns_are_exempt_test() ->
    Yap = new_id(),
    Rugless = new_id(),
    Unlisted = new_id(),
    Opts = test_opts(#{ <<"gas-exempt-spawners">> => [Yap, Rugless] }),
    Throwaway = ar_wallet:new(),
    User = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(User), 10 * ?PRICE), #{}),
    Dao = owned_process([Throwaway], Opts),
    Token = owned_process([Throwaway], Opts),
    Pair = owned_process([Throwaway], Opts),
    Other = owned_process([Throwaway], Opts),
    Later = owned_process([Throwaway], Opts),
    ClaimDef =
        hb_message:commit(
            #{ <<"type">> => <<"Process">>, <<"x">> => new_id(),
                <<"from-process">> => Yap, <<"pair-vault">> => Rugless },
            #{ <<"priv-wallet">> => Throwaway }),
    {ok, _} = hb_cache:write(ClaimDef, Opts),
    Claimer = hb_util:human_id(hb_message:id(ClaimDef, all, Opts)),
    Publish =
        fun(LP, Slot, State) ->
            ok = hb_process_view:update(LP, Slot,
                maps:map(fun(_, V) -> hb_json:encode(V) end, State), full, Opts)
        end,
    Publish(Yap, 1, #{ <<"daos-3">> => [#{ <<"id">> => Dao, <<"registrant">> => address(User) }] }),
    Publish(Rugless, 1,
        #{ <<"launches-0">> => #{ Token => #{ <<"id">> => Token, <<"pair">> => Pair } },
            <<"balances-0">> => #{ <<"id">> => Claimer } }),
    Publish(Unlisted, 1, #{ <<"daos-0">> => [#{ <<"id">> => Other }] }),
    I = instance(Opts),
    ok = lib_gas_ledger:tick(I),
    Msg = fun(Tags) -> hb_message:commit(Tags#{ <<"n">> => new_id() }, Opts) end,
    Deliver =
        fun(From, Tags, O) ->
            hook(<<"delivery">>, Msg(Tags), new_id(), #{ <<"from-process">> => From }, O)
        end,
    % Registered: free, the throwaway owner pays nothing.
    [?assertMatch({ok, _}, Deliver(P, #{}, Opts)) || P <- [Dao, Token, Pair]],
    ?assertEqual(0, spent(Opts, Throwaway)),
    % Claiming a launchpad (in the definition, or a message's own
    % `from-process') is no registration; nor is another launchpad's, or a
    % key that is not a registry bucket.
    ?assertMatch({error, #{ <<"status">> := 402 }}, Deliver(Claimer, #{}, Opts)),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        Deliver(Claimer, #{ <<"from-process">> => Dao }, Opts)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, Deliver(Other, #{}, Opts)),
    % A spawn that names a launchpad in a tag is charged to its signer.
    Spawn =
        hb_message:commit(
            #{ <<"type">> => <<"Process">>, <<"x">> => new_id(), <<"from-process">> => Yap },
            #{ <<"priv-wallet">> => Throwaway }),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        hook(<<"http">>, Spawn, hb_util:human_id(hb_message:id(Spawn, all, Opts)), #{}, Opts)),
    % A user's message to a registered process is the user's to pay.
    ?assertEqual({ok, true}, write(write_req(User, Dao), Opts)),
    ?assertEqual(?PRICE, spent(Opts, User)),
    % A launchpad taken off the list exempts nothing.
    ?assertMatch({error, #{ <<"status">> := 402 }},
        Deliver(Dao, #{}, Opts#{ <<"gas-exempt-spawners">> => [Rugless] })),
    % A later registration needs no config change.
    ?assertMatch({error, #{ <<"status">> := 402 }}, Deliver(Later, #{}, Opts)),
    Publish(Yap, 2, #{ <<"daos-3">> => [#{ <<"id">> => Dao }, #{ <<"id">> => Later }] }),
    ok = lib_gas_ledger:tick(I),
    ?assertMatch({ok, _}, Deliver(Later, #{}, Opts)),
    % A restart keeps the index while the view has not seen the launchpads.
    ok = lib_gas_ledger:flush(I),
    ok = lib_gas_ledger:stop(Opts),
    [hb_process_view:forget(P) || P <- [Yap, Rugless, Unlisted]],
    ?assertMatch({ok, _}, Deliver(Later, #{}, Opts)),
    ?assertMatch({ok, _}, Deliver(Pair, #{}, Opts)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, Deliver(Other, #{}, Opts)).

%% @doc A signed message with no `target' can be put on any process by
%% anyone, so holding one of a victim's messages used to mean charging the
%% victim once per process. Now an assignment is charged only to someone who
%% put the message on that process: its signer when its signature names the
%% process, else the signer of the request that did; otherwise it is refused.
untargeted_replay_is_not_charged_test() ->
    Opts = test_opts(#{}),
    Victim = ar_wallet:new(),
    Attacker = ar_wallet:new(),
    set_desk(Opts,
        maps:merge(deposit(Opts, address(Victim), 10 * ?PRICE),
            deposit(Opts, address(Attacker), 10 * ?PRICE)), #{}),
    P1 = new_id(),
    P2 = new_id(),
    Assign =
        fun(Msg, Proc, Priv, O) ->
            hook(<<"http">>, Msg, Proc,
                #{ <<"priv">> => Priv#{ <<"hook-caller">> => <<"kernel">> } }, O)
        end,
    Untargeted =
        hb_message:commit(#{ <<"action">> => <<"Ping">>, <<"n">> => new_id() },
            #{ <<"priv-wallet">> => Victim }, <<"ans104@1.0">>),
    % On any process, with nobody else naming it: refused, and nobody pays.
    ?assertMatch({error, #{ <<"status">> := 402 }}, Assign(Untargeted, P1, #{}, Opts)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, Assign(Untargeted, P2, #{}, Opts)),
    % POSTed as the request itself, to a path its signature does not cover.
    Direct = Untargeted#{ <<"path">> => <<"/", P2/binary, "~process@1.0/schedule">> },
    ?assertMatch({error, #{ <<"status">> := 402 }},
        Assign(Untargeted, P2, #{ <<"request">> => Direct }, Opts)),
    % A `target' that its signature does not cover names nothing.
    ?assertMatch({error, #{ <<"status">> := 402 }},
        Assign(Untargeted#{ <<"target">> => P2 }, P2, #{}, Opts)),
    ?assertEqual(0, spent(Opts, Victim)),
    % A signed request that names the process: its signer chose it, and pays.
    Chooser =
        hb_message:commit(
            #{ <<"path">> => <<"/", P2/binary, "~process@1.0/schedule">>,
                <<"method">> => <<"POST">> },
            #{ <<"priv-wallet">> => Attacker }),
    ?assertMatch({ok, _}, Assign(Untargeted, P2, #{ <<"request">> => Chooser }, Opts)),
    ?assertEqual(?PRICE, spent(Opts, Attacker)),
    ?assertEqual(0, spent(Opts, Victim)),
    % ...but only for the process it names.
    ?assertMatch({error, #{ <<"status">> := 402 }},
        Assign(Untargeted, P1, #{ <<"request">> => Chooser }, Opts)),
    % Shadow counts the refusal and allows it.
    ?assertMatch({ok, _}, Assign(Untargeted, P1, #{}, Opts#{ <<"gas-mode">> => <<"shadow">> })),
    % The victim's own message to a process it names is the victim's to pay.
    ?assertEqual({ok, true}, write(write_req(Victim, P1), Opts)),
    ?assertEqual(?PRICE, spent(Opts, Victim)).

%%% Chains (GAS_CHAIN_BILLING.md). The scheduler's hook, the worker and the
%%% deliverer are driven here as they drive the ledger on a node.

chain_opts() -> chain_opts(#{}).
chain_opts(Extra) -> test_opts(maps:merge(#{ <<"gas-chain-mode">> => <<"enforce">> }, Extra)).

held(Opts, Wallet) -> held(Opts, Wallet, real).
held(Opts, Wallet, L) -> lib_gas_ledger:get(instance(Opts), {L, held, key(address(Wallet))}, 0).

%% A signed write by `Wallet' to `Proc', over HTTP: the root of a chain.
%% Returns the hook's answer and the slot's assignment as the worker sees it.
c_root(Opts, Wallet, Proc, Tags) ->
    Msg =
        hb_message:commit(
            maps:merge(#{ <<"target">> => Proc, <<"action">> => <<"Go">>, <<"n">> => new_id() }, Tags),
            #{ <<"priv-wallet">> => Wallet },
            <<"ans104@1.0">>
        ),
    Res = hook(<<"http">>, Msg, Proc,
        #{ <<"priv">> => #{ <<"hook-caller">> => <<"kernel">>, <<"ip">> => <<"10.9.0.1">> } }, Opts),
    {Res, #{ <<"body">> => Msg }}.

%% Outbox entry `Key' of slot `FromSlot' of `From', delivered to `Target' by
%% this node's deliverer, with the stamps it signs. `Extra' joins the hook's
%% request (`remote', `location').
c_hop(Opts, From, FromSlot, Key, Target, Tags, Extra) ->
    Msg =
        hb_message:commit(
            maps:merge(
                #{ <<"target">> => Target, <<"action">> => <<"Go">>, <<"from-process">> => From,
                    <<"from-slot">> => FromSlot, <<"from-outbox-key">> => Key },
                Tags),
            Opts),
    Res = hook(<<"delivery">>, Msg, Target, maps:merge(#{ <<"from-process">> => From }, Extra), Opts),
    {Res, #{ <<"admit-policy">> => <<"local">>, <<"admit-process">> => From,
        <<"admit-slot">> => FromSlot, <<"admit-outbox-key">> => Key, <<"body">> => Msg }}.

%% The worker computes slot `Slot' of `Proc' with `Out' outbox entries, and
%% the deliverer loads them.
c_compute(Opts, Proc, Slot, Assignment, Out) ->
    lib_gas_chain:computed(Proc, Slot, Assignment, Out > 0, Opts),
    Out > 0 andalso lib_gas_chain:slot_loaded(Proc, Slot, Out, Opts),
    ok.

chains_json(Opts) -> chains_json(Opts, #{}).
chains_json(Opts, Req) ->
    {ok, #{ <<"body">> := Body }} = chains(#{}, Req, Opts),
    hb_json:decode(Body).

%% @doc A three-hop chain on one node draws every message from its signer's
%% hold, and what is left goes back when nothing of it is in flight. A
%% `From-Chain' the process writes changes nothing. The chain is recorded for
%% `/chains', and its cost becomes the estimate.
chain_three_hops_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    [A, B, C] = [new_id(), new_id(), new_id()],
    {{ok, _}, RootA} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"400">> }),
    ?assertEqual(?PRICE, spent(Opts, W)),
    ?assertEqual(400 - ?PRICE, held(Opts, W)),
    c_compute(Opts, A, 1, RootA, 1),
    {{ok, _}, HopB} = c_hop(Opts, A, 1, <<"1">>, B,
        #{ <<"from-chain">> => <<"1">>, <<"From_Chain">> => <<"2">> }, #{}),
    c_compute(Opts, B, 1, HopB, 1),
    {{ok, _}, HopC} = c_hop(Opts, B, 1, <<"1">>, C, #{}, #{}),
    ?assertEqual(3 * ?PRICE, spent(Opts, W)),
    ?assertEqual(400 - 3 * ?PRICE, held(Opts, W)),
    % The last slot sends nothing: the chain is quiet, the rest goes back.
    c_compute(Opts, C, 1, HopC, 0),
    ?assertEqual(0, held(Opts, W)),
    ?assertEqual(3 * ?PRICE, spent(Opts, W)),
    #{ <<"recent">> := [Last | _], <<"by-action">> := Rollup, <<"in-flight">> := 0 } = chains_json(Opts),
    ?assertMatch(#{ <<"process">> := A, <<"action">> := <<"Go">>, <<"held">> := 400,
        <<"drawn">> := 150, <<"backed">> := 0, <<"ended">> := null,
        <<"released">> := <<"quiet">> }, Last),
    ?assertMatch([#{ <<"chains">> := 1, <<"max-drawn">> := 150, <<"over-estimate">> := 1 }], Rollup),
    {ok, #{ <<"body">> := Est }} =
        estimate(#{}, #{ <<"process">> => A, <<"action">> => <<"Go">> }, Opts),
    ?assertMatch(#{ <<"estimate">> := 150, <<"price">> := ?PRICE }, hb_json:decode(Est)),
    % With no `Gas-Limit', the next write holds the estimate.
    {{ok, _}, _} = c_root(Opts, W, A, #{}),
    ?assertEqual(150 - ?PRICE, held(Opts, W)).

%% @doc A write whose signer cannot hold its limit is refused before anything
%% is assigned, with the chain's fields; nothing is held or spent.
chain_refused_at_start_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 2 * ?PRICE), #{}),
    {Res, _} = c_root(Opts, W, new_id(), #{ <<"gas-limit">> => <<"400">> }),
    ?assertMatch({error, #{ <<"status">> := 402, <<"limit">> := 400, <<"held">> := 0,
        <<"estimate">> := ?PRICE, <<"balance">> := 100, <<"unpayable">> := [] }}, Res),
    ?assertEqual(0, spent(Opts, W)),
    ?assertEqual(0, held(Opts, W)),
    % One it can hold goes through.
    ?assertMatch({{ok, _}, _}, c_root(Opts, W, new_id(), #{ <<"gas-limit">> => <<"100">> })).

%% @doc Concurrent writes each need their own hold: a balance is never
%% reserved twice.
chain_no_oversubscription_test_() ->
    {timeout, 60, fun() ->
        Opts = chain_opts(),
        W = ar_wallet:new(),
        set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
        Self = self(),
        [
            spawn(fun() ->
                {Res, _} = c_root(Opts, W, new_id(), #{ <<"gas-limit">> => <<"400">> }),
                Self ! {res, element(1, Res)}
            end)
        ||
            _ <- lists:seq(1, 10)
        ],
        Results = [receive {res, R} -> R end || _ <- lists:seq(1, 10)],
        ?assertEqual(2, length([ok || ok <- Results])),
        ?assertEqual(2 * ?PRICE, spent(Opts, W)),
        ?assertEqual(2 * (400 - ?PRICE), held(Opts, W))
    end}.

%% @doc A process that messages itself with nobody backing it stops when its
%% chain's hold is spent: exactly `limit / price' assignments, then a 402
%% the deliverer finishes as terminal (never retried).
chain_self_messaging_stops_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    X = new_id(),
    {{ok, _}, Root} = c_root(Opts, W, X, #{ <<"gas-limit">> => <<"200">> }),
    c_compute(Opts, X, 1, Root, 1),
    Loop =
        fun Loop(Slot) ->
            case c_hop(Opts, X, Slot, <<"1">>, X, #{}, #{}) of
                {{ok, _}, Hop} ->
                    c_compute(Opts, X, Slot + 1, Hop, 1),
                    Loop(Slot + 1);
                {Refused, _} -> {Slot, Refused}
            end
        end,
    {Slots, Refused} = Loop(1),
    % The write and three hops: 200 / 50.
    ?assertEqual(4, Slots),
    ?assertMatch({error, #{ <<"status">> := 402, <<"gas">> := <<"exhausted">> }}, Refused),
    ?assertEqual(200, spent(Opts, W)),
    % The deliverer finishes the refused entry: the chain is released, ended.
    lib_gas_chain:entry_done(X, Slots, Opts),
    ?assertEqual(0, held(Opts, W)),
    #{ <<"recent">> := [Last | _], <<"by-action">> := [Row] } = chains_json(Opts),
    ?assertMatch(#{ <<"ended">> := <<"exhausted">>, <<"drawn">> := 200 }, Last),
    ?assertMatch(#{ <<"ended">> := 1, <<"overruns">> := 1 }, Row),
    ?assertMatch(#{ <<"chain">> := #{ <<"ended">> := [_] } }, account_json(Opts, W)).

%% @doc Past the hold, the process that sends pays, from the grants made to
%% it, and runs exactly until they are spent. A token's Credit-Notice to a
%% recipient that loops charges the recipient's backers, never the token's.
chain_backing_pays_past_the_hold_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    [Fan, TokenFan] = [ar_wallet:new(), ar_wallet:new()],
    Token = new_id(),
    X = new_id(),
    set_desk(Opts,
        maps:merge(deposit(Opts, address(W), 1000),
            #{
                address(Fan) =>
                    #{ <<"d">> => #{ token(Opts) => 1000 }, <<"g">> => #{ X => [2 * ?PRICE, 0, null, 1] } },
                address(TokenFan) =>
                    #{ <<"d">> => #{ token(Opts) => 1000 }, <<"g">> => #{ Token => [1000, 0, null, 1] } }
            }),
        #{}),
    % The transfer holds itself and the notice.
    {{ok, _}, Root} = c_root(Opts, W, Token, #{ <<"gas-limit">> => <<"100">> }),
    c_compute(Opts, Token, 1, Root, 1),
    {{ok, _}, Notice} = c_hop(Opts, Token, 1, <<"1">>, X, #{ <<"action">> => <<"Credit-Notice">> }, #{}),
    c_compute(Opts, X, 1, Notice, 1),
    ?assertEqual(100, spent(Opts, W)),
    % X loops: past the hold, X's backer pays, twice, then X stops.
    {{ok, _}, L1} = c_hop(Opts, X, 1, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 2, L1, 1),
    {{ok, _}, L2} = c_hop(Opts, X, 2, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 3, L2, 1),
    ?assertMatch({{error, #{ <<"gas">> := <<"exhausted">> }}, _}, c_hop(Opts, X, 3, <<"1">>, X, #{}, #{})),
    ?assertEqual(2 * ?PRICE, spent(Opts, Fan)),
    ?assertEqual(0, spent(Opts, TokenFan)),
    ?assertEqual(100, spent(Opts, W)),
    {ok, #{ <<"body">> := XAccount }} = account(#{}, #{ <<"account">> => X }, Opts),
    ?assertMatch(#{ <<"chain">> := #{ <<"backed">> := 100 } }, hb_json:decode(XAccount)).

%% @doc A hop that leaves for another node takes the other node's estimate
%% for its target out of the hold, and is no longer in flight here. A node
%% that does not take our gas ends the hop, and a write whose chains reach it
%% is refused at the start. The node that receives a push bills the signer
%% of the push (the sending node's float), whatever its trust in that node.
chain_cross_node_test() ->
    Opts = chain_opts(),
    I = instance(Opts),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    A = new_id(),
    Far = new_id(),
    Loc = <<"https://peer.test:8443">>,
    lib_gas_ledger:cache_put(I, {peer, Loc}, payable, ?PEER_MS),
    lib_gas_ledger:cache_put(I, {peer_est, Loc, key(Far), <<"Go">>}, 200, ?PEER_MS),
    {{ok, _}, Root} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"300">> }),
    c_compute(Opts, A, 1, Root, 1),
    Leave =
        fun(Slot) ->
            c_hop(Opts, A, Slot, <<"1">>, Far, #{},
                #{ <<"remote">> => true, <<"location">> => <<Loc/binary, "/", Far/binary, "~process@1.0/schedule">> })
        end,
    ?assertMatch({{ok, _}, _}, Leave(1)),
    % The forward is drawn and the chain is quiet: 50 + 200, 50 back.
    ?assertEqual(250, spent(Opts, W)),
    ?assertEqual(0, held(Opts, W)),
    #{ <<"recent">> := [Last | _] } = chains_json(Opts),
    ?assertMatch(#{ <<"forwarded">> := #{ Loc := 200 }, <<"drawn">> := 250 }, Last),
    {ok, #{ <<"body">> := Est }} =
        estimate(#{}, #{ <<"process">> => A, <<"action">> => <<"Go">> }, Opts),
    ?assertMatch(#{ <<"estimate">> := 250, <<"nodes">> := [Loc], <<"unpayable">> := [] },
        hb_json:decode(Est)),
    % The peer turns out not to take our gas: the hop ends, and a write
    % whose chains reach it is refused before anything runs.
    lib_gas_ledger:cache_put(I, {peer, Loc}, unpayable, ?PEER_MS),
    {{ok, _}, Root2} = c_root(Opts, W, new_id(), #{}),
    c_compute(Opts, A, 2, Root2, 1),
    {Ended, _} = Leave(2),
    ?assertMatch({error, #{ <<"gas">> := <<"unpayable">> }}, Ended),
    ?assertMatch({{error, #{ <<"status">> := 402, <<"unpayable">> := [Loc] }}, _},
        c_root(Opts, W, A, #{})),
    % The far side: a push signed by our node's wallet is a write by that
    % wallet. Its float holds the far node's estimate, under any trust.
    Peer = ar_wallet:new(),
    lists:foreach(
        fun(Policy) ->
            FarOpts =
                chain_opts(#{ <<"scheduler-admission">> =>
                    #{ <<"peers">> => [#{ <<"address">> => address(Peer), <<"policy">> => Policy }] } }),
            set_desk(FarOpts, deposit(FarOpts, address(Peer), 1000), #{}),
            Push =
                hb_message:commit(
                    #{ <<"target">> => Far, <<"action">> => <<"Go">>, <<"from-process">> => A,
                        <<"from-slot">> => 1, <<"from-outbox-key">> => <<"1">> },
                    #{ <<"priv-wallet">> => Peer }, <<"ans104@1.0">>),
            ?assertMatch({ok, _}, hook(<<"http">>, Push, Far,
                #{ <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } }, FarOpts)),
            ?assertEqual(?PRICE, spent(FarOpts, Peer))
        end,
        [<<"trusted">>, <<"verified">>, <<"none">>]
    ).

%% @doc A spawn in a chain draws the spawn price from the hold: a launch is
%% paid by the launcher, with no list of launchpads.
chain_launch_paid_by_launcher_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    Spawn = 1000000,
    set_desk(Opts, deposit(Opts, address(W), 2 * Spawn), #{}),
    Pad = new_id(),
    {{ok, _}, Root} =
        c_root(Opts, W, Pad, #{ <<"gas-limit">> => integer_to_binary(Spawn + ?PRICE) }),
    c_compute(Opts, Pad, 1, Root, 1),
    Child =
        hb_message:commit(
            #{ <<"type">> => <<"Process">>, <<"from-process">> => Pad, <<"from-slot">> => 1,
                <<"from-outbox-key">> => <<"1">>, <<"n">> => new_id() },
            Opts),
    ChildID = hb_util:human_id(hb_message:id(Child, all, Opts)),
    ?assertMatch({ok, _}, hook(<<"delivery">>, Child, ChildID, #{ <<"from-process">> => Pad }, Opts)),
    ?assertEqual(Spawn + ?PRICE, spent(Opts, W)).

%% @doc Nobody is exempt under chains: a key in `gas_exempt_signers' and the
%% node's own key pay for their chains like any wallet, and are refused like
%% one when they cannot.
chain_nobody_is_exempt_test() ->
    Op = ar_wallet:new(),
    Opts = chain_opts(#{ <<"gas-exempt-signers">> => [address(Op)] }),
    Node = hb_util:human_id(ar_wallet:to_address(maps:get(<<"priv-wallet">>, Opts))),
    set_desk(Opts, maps:merge(deposit(Opts, address(Op), 1000), deposit(Opts, Node, ?PRICE)), #{}),
    [A, B] = [new_id(), new_id()],
    {{ok, _}, Root} = c_root(Opts, Op, A, #{ <<"gas-limit">> => <<"100">> }),
    c_compute(Opts, A, 1, Root, 1),
    {{ok, _}, Hop} = c_hop(Opts, A, 1, <<"1">>, B, #{}, #{}),
    c_compute(Opts, B, 1, Hop, 0),
    ?assertEqual(2 * ?PRICE, spent(Opts, Op)),
    #{ <<"recent">> := [Last | _] } = chains_json(Opts),
    ?assertMatch(#{ <<"drawn">> := 100, <<"backed">> := 0 }, Last),
    ?assertEqual(key(address(Op)), key(maps:get(<<"payer">>, Last))),
    % The node's own key: one write's worth, then refused.
    NodeWrite = fun() -> hook(<<"local">>, hb_message:commit(#{ <<"target">> => A, <<"n">> => new_id() }, Opts), A, #{}, Opts) end,
    ?assertMatch({ok, _}, NodeWrite()),
    ?assertMatch({error, #{ <<"status">> := 402 }}, NodeWrite()).

%% @doc Hops spend the welcome writes a wallet was given, and a hop never
%% gives any.
chain_welcome_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    set_desk(Opts, #{}, #{ token(Opts) => 10000 }),
    [A, B] = [new_id(), new_id()],
    % Three welcome writes: the write and two hops.
    {{ok, _}, Root} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"150">> }),
    c_compute(Opts, A, 1, Root, 1),
    {{ok, _}, Hop} = c_hop(Opts, A, 1, <<"1">>, B, #{}, #{}),
    c_compute(Opts, B, 1, Hop, 1),
    {{ok, _}, Hop2} = c_hop(Opts, B, 1, <<"1">>, A, #{}, #{}),
    c_compute(Opts, A, 2, Hop2, 1),
    ?assertMatch(#{ <<"welcome">> := #{ <<"granted">> := 3, <<"left">> := 0 } }, account_json(Opts, W)),
    ?assertMatch({{error, #{ <<"gas">> := <<"exhausted">> }}, _}, c_hop(Opts, A, 2, <<"1">>, B, #{}, #{})),
    % A hop's payer that was never welcomed is not welcomed by it.
    Never = ar_wallet:new(),
    Ctx = (context(instance(Opts), real,
        #{ class => <<"write">>, target => key(A), process => A, msg => #{}, special => none,
            payers => [] }, #{}, Opts))#{ account => key(address(Never)), display => address(Never),
            welcome => spend },
    ?assertMatch({refused, _}, pay(Ctx, ?PRICE)),
    ?assertMatch(#{ <<"welcome">> := #{ <<"granted">> := 0 } }, account_json(Opts, Never)).

%% @doc In shadow the chain model runs beside the model in force, on its own
%% ledger, and never refuses or ends anything.
chain_shadow_never_refuses_test() ->
    Opts0 = chain_opts(#{ <<"gas-chain-mode">> => <<"shadow">> }),
    W = ar_wallet:new(),
    X = new_id(),
    Opts = Opts0#{ <<"gas-exempt-processes">> => [X] },
    set_desk(Opts, deposit(Opts, address(W), 100), #{}),
    % The model in force charges the write; the chain model would refuse it.
    ?assertMatch({{ok, _}, _}, c_root(Opts, W, X, #{ <<"gas-limit">> => <<"400">> })),
    ?assertEqual(?PRICE, spent(Opts, W)),
    ?assertEqual(0, held(Opts, W, ?CHAIN_LEDGER)),
    {{ok, _}, Root} = c_root(Opts, W, X, #{}),
    ?assertEqual(0, held(Opts, W, ?CHAIN_LEDGER)),
    c_compute(Opts, X, 1, Root, 1),
    % Past its one-write hold, with nobody backing X: would end, allowed.
    {{ok, _}, Hop} = c_hop(Opts, X, 1, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 2, Hop, 0),
    ?assertEqual(2 * ?PRICE, spent(Opts, W)),
    ?assertEqual(0, held(Opts, W, ?CHAIN_LEDGER)),
    #{ <<"mode">> := <<"shadow">>, <<"recent">> := [Last | _] } = chains_json(Opts),
    ?assertMatch(#{ <<"ended">> := <<"exhausted">> }, Last).

%% @doc A restart releases every hold (chains are in memory); estimates and
%% the rollup are kept.
chain_restart_releases_holds_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    A = new_id(),
    B = new_id(),
    {{ok, _}, Root} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"300">> }),
    c_compute(Opts, A, 1, Root, 1),
    {{ok, _}, Hop} = c_hop(Opts, A, 1, <<"1">>, B, #{}, #{}),
    c_compute(Opts, B, 1, Hop, 0),
    {{ok, _}, _} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"300">> }),
    ?assertEqual(250, held(Opts, W)),
    ok = lib_gas_ledger:flush(instance(Opts)),
    ok = lib_gas_ledger:stop(Opts),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    ?assertEqual(0, held(Opts, W)),
    ?assertEqual(3 * ?PRICE, spent(Opts, W)),
    {ok, #{ <<"body">> := Est }} =
        estimate(#{}, #{ <<"process">> => A, <<"action">> => <<"Go">> }, Opts),
    ?assertMatch(#{ <<"estimate">> := 100 }, hb_json:decode(Est)),
    ?assertMatch(#{ <<"by-action">> := [#{ <<"chains">> := 1 }] }, chains_json(Opts)).

%% @doc A top-up the price table makes free (`free') is free all the way under
%% chains too: a wallet with no gas can still pay in.
chain_free_top_up_test() ->
    Opts = chain_opts(),
    Token = token(Opts),
    set_desk(Opts, #{}, #{},
        #{ <<"free">> =>
            [#{ <<"process">> => Token, <<"action">> => <<"Transfer">>,
                <<"recipient">> => desk_id(Opts), <<"min-quantity">> => 100 }] }),
    Broke = ar_wallet:new(),
    TopUp = #{ <<"action">> => <<"Transfer">>, <<"recipient">> => desk_id(Opts), <<"quantity">> => <<"600">> },
    ?assertMatch({{error, #{ <<"status">> := 402 }}, _}, c_root(Opts, Broke, Token, TopUp)),
    Rich = ar_wallet:new(),
    publish_balance(Opts, Token, Rich, 1000),
    {{ok, _}, Root} = c_root(Opts, Rich, Token, TopUp),
    c_compute(Opts, Token, 1, Root, 1),
    {{ok, _}, Notice} = c_hop(Opts, Token, 1, <<"1">>, desk_id(Opts),
        #{ <<"action">> => <<"Credit-Notice">> }, #{}),
    c_compute(Opts, desk_id(Opts), 1, Notice, 0),
    ?assertEqual(0, spent(Opts, Rich)),
    #{ <<"recent">> := [Last | _] } = chains_json(Opts),
    ?assertMatch(#{ <<"payer">> := <<"free">>, <<"ended">> := null }, Last).

%% @doc Rollback-safe: every row a chain run writes to the store holds only
%% atoms the build before chains already wrote. An older build reads rows back
%% with binary_to_term(.., [safe]), which refuses a new atom, and its ledger
%% would not start (found on the rollback test, 2026-12-05).
chain_rows_are_rollback_safe_test() ->
    lists:foreach(
        fun(Mode) ->
            [A, X] = [new_id(), new_id()],
            % In shadow the model in force charges a delivery to its sender's owner: these have none.
            Opts = chain_opts(#{ <<"gas-chain-mode">> => Mode, <<"gas-exempt-processes">> => [A, X] }),
            W = ar_wallet:new(),
            Fan = ar_wallet:new(),
            set_desk(Opts,
                maps:merge(deposit(Opts, address(W), 1000),
                    #{ address(Fan) => #{ <<"d">> => #{ token(Opts) => 1000 },
                        <<"g">> => #{ X => [1000, 0, null, 1] } } }),
                #{ token(Opts) => 10000 }),
            {{ok, _}, Root} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"100">> }),
            c_compute(Opts, A, 1, Root, 1),
            {{ok, _}, Hop} = c_hop(Opts, A, 1, <<"1">>, X, #{}, #{}),
            c_compute(Opts, X, 1, Hop, 1),
            {{ok, _}, Backed} = c_hop(Opts, X, 1, <<"1">>, X, #{}, #{}),
            c_compute(Opts, X, 2, Backed, 0),
            % A welcome, on whichever ledger the chain model keeps.
            {_, _} = c_root(Opts, ar_wallet:new(), A, #{}),
            ok = lib_gas_ledger:flush(instance(Opts)),
            Prefix = <<"gas-ledger/", (hb_util:encode(lib_gas_ledger_name(Opts)))/binary, "/r">>,
            Store = hb_opts:get(store, no_store, Opts),
            {ok, Children} = hb_store:list(Store, Prefix, Opts),
            Atoms =
                lists:usort(lists:flatmap(
                    fun(Child) ->
                        {ok, Bin} = hb_store:read(Store, <<Prefix/binary, "/", Child/binary>>, Opts),
                        atoms_in(binary_to_term(Bin))
                    end,
                    Children)),
            Known = [real, shadow, spent, gspent, credit, poolcredit, pool, welcome,
                welcome_granted, issued_total, matched, matched_once, matched_total, spawned,
                true, false, undefined, null],
            ?assert(length(Children) > 0),
            ?assertEqual([], Atoms -- Known),
            ok = lib_gas_ledger:stop(Opts)
        end,
        [<<"enforce">>, <<"shadow">>]
    ).

atoms_in(A) when is_atom(A) -> [A];
atoms_in(T) when is_tuple(T) -> atoms_in(tuple_to_list(T));
atoms_in(L) when is_list(L) -> lists:flatmap(fun atoms_in/1, L);
atoms_in(M) when is_map(M) -> atoms_in(maps:to_list(M));
atoms_in(_) -> [].

%% @doc Shadow follows a chain past where enforce would end it: the readout has
%% its whole cost (`would-draw') and the hop it would stop at, and the estimate
%% learns the whole cost, so the next such chain's default hold covers it.
chain_shadow_learns_full_cost_test() ->
    [A, B, C] = [new_id(), new_id(), new_id()],
    Opts = chain_opts(#{ <<"gas-chain-mode">> => <<"shadow">>, <<"gas-exempt-processes">> => [A, B, C] }),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 10000), #{}),
    Run = fun(Slot) ->
        {{ok, _}, Root} = c_root(Opts, W, A, #{}),
        c_compute(Opts, A, Slot, Root, 1),
        {{ok, _}, H1} = c_hop(Opts, A, Slot, <<"1">>, B, #{}, #{}),
        c_compute(Opts, B, Slot, H1, 1),
        {{ok, _}, H2} = c_hop(Opts, B, Slot, <<"1">>, C, #{}, #{}),
        c_compute(Opts, C, Slot, H2, 0),
        #{ <<"recent">> := [Last | _] } = chains_json(Opts),
        Last
    end,
    % The default hold is one write: the first hop would end, and the chain's
    % whole cost is still seen.
    First = Run(1),
    ?assertMatch(#{ <<"ended">> := <<"exhausted">>, <<"would-end-at">> := B, <<"would-draw">> := 150,
        <<"held">> := ?PRICE }, First),
    {ok, #{ <<"body">> := Est }} = estimate(#{}, #{ <<"process">> => A, <<"action">> => <<"Go">> }, Opts),
    ?assertMatch(#{ <<"estimate">> := 150 }, hb_json:decode(Est)),
    % Learned: the next chain holds 150 and runs to its end.
    Second = Run(2),
    ?assertMatch(#{ <<"ended">> := null, <<"would-draw">> := 150, <<"held">> := 150 }, Second),
    #{ <<"by-action">> := [Row] } = chains_json(Opts),
    ?assertMatch(#{ <<"chains">> := 2, <<"max-drawn">> := 150, <<"beyond-units">> := 100 }, Row).
