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
-export([account/3, pool/3, top/3, prices/3, chains/3, settlement/3]).
%% The node's instance, started only with the node's own options, for
%% `lib_gas_chain' (`node_instance/1'). Not a key.
-export([node_instance/1, boot/1]).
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
%% Chains (`GAS_CHAIN_BILLING.md', `lib_gas_chain'): the most released
%% chains `/chains' lists.
-define(CHAIN_RECENT, 1000).
%% The writes a chain of a process never measured holds (twice this), unless
%% `gas_chain_default_writes' says otherwise.
-define(CHAIN_DEFAULT_WRITES, 20).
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
%% How soon an answer whose origin is not held here is posted again.
-define(ORIGIN_RETRY_S, 600).
%% A push the sending node's clearing account cannot cover yet is asked
%% again after this many seconds (`402 awaiting-settlement').
-define(SETTLE_RETRY_S, 15).
%% A write priced `root' while no root price is known is asked again after
%% this many seconds.
-define(ROOT_RETRY_S, 60).
%% The root operations a holder authors (pusd.lua ROOT_ACTIONS, `holder'):
%% the first `root-endorse' of such an item on a node charges its signer the
%% `root' class (paralith-mono LEDGERS_V3.md 14). Every other root operation
%% is a committee's, priced as a write.
-define(HOLDER_ROOT_ACTIONS,
    [<<"transfer">>, <<"ledger-enter">>, <<"bridge-redeem">>, <<"float-seed">>]).
%% Signed controls: a `POST' its handler authorises by the signature on the
%% message itself, which never covers the path it is posted to -- a peer's
%% location record or root endorsement request, the operator's controls, a
%% hosted wallet's controllers. Each is priced as a write and charged to that
%% signer (`price_request/3'), at most once per signed message. A replay of a
%% control whose handler is idempotent (`served') is answered again, free; of
%% any other (`once') it is refused before its handler runs (`claim_control/5').
-define(CONTROLS, [
    {[<<"~bridge-attestor@1.0">>, <<"root-endorse">>], served},
    {[<<"~location@1.0">>, <<"known">>], served},
    {[<<"~location@1.0">>, <<"node">>], once},
    {[<<"~gas-ledger@1.0">>, <<"topup">>], once},
    {[<<"~cache@1.0">>, <<"write">>], served},
    {[<<"~local-name@1.0">>, <<"register">>], once},
    {[<<"~router@1.0">>, <<"routes">>], once},
    {[<<"~tunnel@1.0">>, <<"connect">>], once},
    {[<<"~tunnel@1.0">>, <<"register">>], once},
    {[<<"~tls@1.0">>, <<"challenge">>], once},
    {[<<"~secret@1.0">>, <<"generate">>], once},
    {[<<"~secret@1.0">>, <<"import">>], once},
    {[<<"~secret@1.0">>, <<"commit">>], once},
    {[<<"~secret@1.0">>, <<"export">>], served},
    {[<<"~secret@1.0">>, <<"sync">>], once}
]).

device_info(_) ->
    #{
        exports =>
            [
                <<"estimate">>, <<"price">>, <<"balance">>, <<"charge">>,
                <<"topup">>, <<"schedule">>, <<"account">>, <<"pool">>,
                <<"top">>, <<"prices">>, <<"chains">>, <<"settlement">>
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
    case retired_target(request_of(Req, Opts), Opts) of
        true -> {error, #{ <<"status">> => 410, <<"body">> => <<"retired">> }};
        false -> p4_price(Req, Opts)
    end.

%% A request to a process this node retired (`process-compute-deny'): it is
%% never computed here, so a read of it is answered 410 before anything runs.
retired_target(Request, Opts) ->
    case hb_opts:get(<<"process-compute-deny">>, [], Opts) of
        [] -> false;
        Listed ->
            Path = hb_util:bin(hb_maps:get(<<"path">>, Request, <<>>, Opts#{ <<"hashpath">> => ignore })),
            [First | _] = binary:split(string:trim(Path, leading, "/"), [<<"~">>, <<"/">>, <<"?">>, <<"&">>]),
            byte_size(First) == 43 andalso
                lists:member(string:lowercase(First),
                    [string:lowercase(hb_util:bin(P)) || P <- deny_list(Listed)])
    end.

deny_list(L) when is_list(L) -> L;
deny_list(B) when is_binary(B) -> [string:trim(X) || X <- binary:split(B, <<",">>, [global]), X =/= <<>>];
deny_list(M) when is_map(M) -> maps:values(M);
deny_list(_) -> [].

p4_price(Req, Opts) ->
    case mode(Opts) of
        off -> {ok, 0};
        shadow -> {ok, 0};
        enforce ->
            Request = request_of(Req, Opts),
            case lib_gas_ledger:running(Opts) == undefined andalso free_read(Request, Opts) of
                % The ledger is still loading at boot: an unsigned read is
                % served without it (the live tables price it at 0), and a
                % write, or a signed read, waits for the ledger alone.
                true -> {ok, 0};
                false ->
                    I = instance(Opts),
                    {Price, _Quote} = price_request(I, Request, Opts),
                    {ok, Price}
            end
    end.

%% An unsigned GET or HEAD.
free_read(Request, Opts) ->
    Method = string:uppercase(hb_util:bin(hb_maps:get(<<"method">>, Request, <<"GET">>,
        Opts#{ <<"hashpath">> => ignore }))),
    (Method == <<"GET">> orelse Method == <<"HEAD">>) andalso
        not hb_maps:is_key(<<"commitments">>, Request, Opts#{ <<"hashpath">> => ignore }).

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
                    _ ->
                        % A signed control that did not apply may be sent again.
                        release_control(request_of(Req, Opts), Opts),
                        {ok, 0}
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
%% own balance (`balance'), what its chains hold of it (`held') and the
%% difference (`spendable'), which is what a write can reserve: a client
%% shows and preflights against `spendable' (paralith-mono LEDGERS_V3.md
%% 12.8 c).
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
                {false, #{ account := undefined }} -> json(balance_view(0, 0));
                {false, #{ account := Acc }} ->
                    Held =
                        case chain_mode(Opts) of
                            off -> 0;
                            _ -> lib_gas_ledger:get(I, {chain_ledger(Opts), <<"held">>, Acc}, 0)
                        end,
                    json(balance_view(own_balance(Ctx), Held));
                {true, _} when Price == 0 -> {ok, true};
                {true, #{ account := undefined }} ->
                    refused(I, Mode, no_payer(Quote)),
                    case {Mode, Quote} of
                        {enforce, #{ control := true }} ->
                            {error, #{
                                <<"status">> => 422,
                                <<"body">> =>
                                    <<"A signed control needs exactly one private-key "
                                        "signer on the message itself.">>
                            }};
                        _ -> admission(Mode, 0)
                    end;
                {true, _} ->
                    case available(Ctx, Price) of
                        {ok, Kind} ->
                            case claim_control(I, Mode, Quote, Request, Opts) of
                                ok when Kind == own -> admission(Mode, own_balance(Ctx));
                                ok -> {ok, true};
                                paid -> {ok, true};
                                applied ->
                                    refused(I, Mode, control_replay),
                                    {error, #{
                                        <<"status">> => 409,
                                        <<"body">> =>
                                            <<"This signed control was already applied. "
                                                "Sign it again to repeat it.">>
                                    }}
                            end;
                        {refused, Reason} ->
                            refused(I, Mode, Reason),
                            admission(Mode, own_balance(Ctx))
                    end
            end
    end.

balance_view(Balance, Held) ->
    #{ <<"balance">> => Balance, <<"held">> => Held, <<"spendable">> => max(0, Balance - Held) }.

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
                    case charge_control(Ctx, Mode) of
                        false -> {ok, true};
                        true ->
                            case {Mode, pay(Ctx, Quantity)} of
                                {_, {ok, _}} -> {ok, true};
                                {shadow, {refused, Reason}} ->
                                    refused(I, shadow, Reason),
                                    {ok, true};
                                {enforce, {refused, Reason}} ->
                                    refused(I, enforce, Reason),
                                    uncharge_control(Ctx, Mode),
                                    payment_required(Quantity, own_balance(Ctx))
                            end
                    end
            end
    end.

%% A `served' control whose charge was refused is charged when it is next sent.
uncharge_control(#{ i := I, quote := #{ control := true, replay := served }, request := Request,
        opts := Opts }, enforce) ->
    lib_gas_ledger:delete(I, control_key(Request, Opts));
uncharge_control(_, _) -> ok.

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
%% allow, or a 402 to refuse. In enforce the ledger fails closed: a crash, a
%% ledger that did not start, or no price table yet is a 503 to retry
%% (`not_ready/1'); in shadow they are counted and allowed.
schedule(_Base, Req, Opts) ->
    case hb_private:get(<<"hook-caller">>, Req, Opts) of
        <<"kernel">> ->
            try schedule_hook(Req, Opts)
            catch Class:Reason:Stack ->
                ?event(warning, {gas_schedule_hook_crash, Class, Reason, {trace, Stack}}),
                catch metric(instance(Opts), inc, gas_hook_errors_total, []),
                case mode(Opts) of
                    enforce -> not_ready(hook_crash);
                    _ -> {ok, Req}
                end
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

%% A 503 the deliverer and clients retry: the ledger cannot price this yet.
not_ready(Why) ->
    {error, #{
        <<"status">> => 503,
        <<"retry-after">> => 5,
        <<"body">> => <<"Gas ledger not ready: ", (atom_to_binary(Why))/binary>>
    }}.

%% @doc Charge one assignment the way it was before chains. With no price
%% table yet, everything passes (fail-open, `gas_desk_refresh_age_seconds').
%% Nobody is exempt. An assignment that nobody can be named for is refused:
%% nothing is free because it has no single payer.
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
        {undefined, _} when Mode == enforce ->
            count_special(I, Quote0#{ special => no_prices }),
            not_ready(no_prices);
        {undefined, _} ->
            count_special(I, Quote0#{ special => no_prices }),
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

%% @doc Who pays for an assignment: `undefined' (nobody can be named), or
%% `{Display, Key}'. A delivery is paid by the owner of the process that sent
%% it; anything else by the private-key signer of the message itself. Nobody
%% is exempt, in any mode (`gas_exempt_*' are read and ignored).
assignment_payer(I, <<"delivery">>, Req, _Msg, Opts) ->
    case hb_maps:get(<<"from-process">>, Req, undefined, Opts) of
        undefined -> undefined;
        From -> one_payer(owner_signers(I, hb_util:bin(From), Opts), Opts)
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

one_payer([Signer], _Opts) ->
    Display = hb_util:committer_address(Signer),
    {Display, key(Display)};
one_payer(_, _Opts) -> undefined.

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
        signature_ids(Msg, Opts) ++ admission_ids(Msg, Opts)
    );
already_assigned(_, _, _) -> false.

%% @doc The ID the scheduler also indexes an admitted outbox entry under
%% (`dev_scheduler_admission:ids/2'): the same entry signed again is already
%% assigned, and refused 409 by the scheduler, so the hook must not charge
%% it (paralith-mono LEDGERS_V3.md 12.8 a2).
admission_ids(Msg, Opts) ->
    Get = fun(K) -> hb_maps:get(K, Msg, undefined, Opts) end,
    case {Get(<<"from-process">>), Get(<<"from-slot">>), Get(<<"from-outbox-key">>)} of
        {P, S, K} when is_binary(P), S =/= undefined, K =/= undefined ->
            try [lib_gas_chain:admission_id(P, S, K)]
            catch _:_ -> []
            end;
        _ -> []
    end.

%% @doc The IDs of a message's signature commitments, as the scheduler keys
%% them (`dev_scheduler_cache:signature_ids/2').
signature_ids(Msg, Opts) ->
    Comms = hb_cache:ensure_all_loaded(hb_maps:get(<<"commitments">>, Msg, #{}, Opts), Opts),
    [hb_util:human_id(ID) || {ID, C} <- maps:to_list(Comms), is_map(C), is_map_key(<<"committer">>, C)].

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
            % A free Transfer is one the desk will credit: at least the
            % rule's minimum, the desk's `min-share' (below which it refunds
            % instead of crediting) and the write it pays for.
            Needed = lists:max([Min, 1, units(Prices, Target, Price), min_share(Prices, Target)]),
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

%% The desk's `min-share' for token `T', in its units.
min_share(#{ min_share := M }, T) when is_map(M) -> maps:get(T, M, 0);
min_share(Prices = #{ min_share := M }, T) when is_integer(M), M > 0 -> units(Prices, T, M);
min_share(_, _) -> 0.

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
%%% Whoever starts a chain pays for all of it (Tyler, 2026-12-06), and no
%%% message of a chain is dropped silently.
%%%
%%% A signed write reserves gas for its whole chain: twice the estimate for
%%% its process and `Action' (the most such a chain has cost; for an `Action'
%%% never measured, the process's largest estimate, else
%%% `gas_chain_default_writes' writes), or its `Gas-Limit' if that is more,
%%% is held from what its signer can spend. Every message the chain causes on
%%% this node is paid from that hold. Past the hold the signer pays from what
%%% it has that none of its chains holds, never below zero; then the grants
%%% made to the sending process pay (as they do for a chain whose payer is
%%% unknown); with none left the message is not assigned (in enforce,
%%% a 402 with `gas: exhausted', which the deliverer finishes as terminal),
%%% and a warning names the process, sender, payer and units. A message that
%%% leaves for another node takes a forward out of the hold, the other node's
%%% estimate for its target, owed to that node and paid to it by settlement
%%% (`/settlement'); that node holds it for the push from the clearing
%%% account it keeps for this node, never from a float of this node's
%%% (paralith-mono LEDGERS_V3.md 12.5).
%%%
%%% Which chain a message belongs to, what of a chain is in flight, and its
%%% release, are `lib_gas_chain''s: the worker and the deliverer drive them
%%% too. Chain state is durable: a restart keeps every chain, its hold and
%%% its membership.

chain_mode(Opts) -> lib_gas_chain:mode(Opts).

chain_ledger(Opts) -> lib_gas_chain:ledger(Opts).

chain_assignment(I, L, Mode, Req, Msg, Opts) ->
    case prices_of(I) of
        undefined when Mode == enforce -> not_ready(no_prices);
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
    % A hop that leaves draws once per entry, across restarts: its row is
    % durable, and closed when the entry lands or ends
    % (`lib_gas_chain:entry_finished/5').
    Depart = Remote andalso departure_key(C),
    New =
        lib_gas_ledger:cache_insert_new(I, Once, true, TTL) andalso
            (Remote orelse L == ?CHAIN_LEDGER orelse not already_assigned(ProcID, Msg, Opts))
            andalso (Depart == false orelse
                lib_gas_ledger:insert_new(I, {Depart, #{ <<"chain">> => 0, <<"at">> => now_ms() }})),
    case New of
        false -> {ok, Req};
        true ->
            Res =
                case Source of
                    <<"delivery">> -> chain_hop(C#{ depart => Depart });
                    _ -> chain_root(C)
                end,
            case Res of
                {error, _} ->
                    lib_gas_ledger:cache_delete(I, Once),
                    Depart =/= false andalso lib_gas_ledger:remove(I, Depart);
                _ -> ok
            end,
            Res
    end.

%% The durable row of a hop that leaves, by its entry; `false' for a
%% delivery that names none.
departure_key(#{ l := L, req := Req, msg := Msg, opts := Opts }) ->
    case lib_gas_chain:origin_key(
            hb_maps:get(<<"from-process">>, Req,
                hb_maps:get(<<"from-process">>, Msg, undefined, Opts), Opts),
            hb_maps:get(<<"from-slot">>, Msg, undefined, Opts),
            hb_maps:get(<<"from-outbox-key">>, Msg, undefined, Opts),
            #{}, Opts) of
        {origin, P, Slot, Key} -> {L, <<"cdepart">>, P, Slot, Key};
        _ -> false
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
%% write by this node's key on the node it is pushed to. A push that answers a
%% hop this node sent (`answer_of/1') is a hop of that hop's chain instead.
chain_root(C0 = #{ i := I, mode := Mode }) ->
    case action_priced(C0) of
        #{ price := undefined } ->
            metric(I, inc, gas_chain_refused_total, [no_root_price, Mode]),
            {error, #{
                <<"status">> => 503,
                <<"body">> => <<"No root price is known yet.">>,
                <<"retry-after">> => integer_to_binary(?ROOT_RETRY_S)
            }};
        C -> chain_root_priced(C)
    end.

chain_root_priced(C = #{ i := I, mode := Mode }) ->
    case answer_of(C) of
        {ok, CId, Payer} -> chain_answer(C, CId, Payer);
        not_found when Mode == enforce ->
            % An answer to a hop this node holds no row of: never sent, or
            % sent longer ago than its row is kept. Refused for now, never for
            % good: the entry stays with its sender's deliverer, to retry or
            % to be sent again on a chain of its own.
            metric(I, inc, gas_chain_refused_total, [unknown_origin, Mode]),
            {error, #{
                <<"status">> => 503,
                <<"body">> => <<"Gas origin unknown: no hop of that slot to this sender is held here.">>,
                <<"retry-after">> => integer_to_binary(?ORIGIN_RETRY_S)
            }};
        _ -> chain_start(C)
    end.

chain_start(C = #{ i := I, l := L, req := Req, msg := Msg, opts := Opts, source := Source,
        proc := ProcID, price := Price, class := Class }) ->
    Action = action_of(Msg, Opts),
    {EstP, EstA} = estimate_key(C),
    Estimate =
        case Class of
            % A spawn costs what spawns of its module cost: held once, not
            % twice. Of a module never measured, two spawn prices.
            <<"spawn">> ->
                case lib_gas_chain:estimate(I, L, EstP, EstA) of
                    undefined -> 2 * Price;
                    Learned -> max(Price, Learned)
                end;
            _ -> estimate_units(I, L, EstP, EstA, Price, Opts)
        end,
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
            case Price > 0 andalso not push(C) andalso free_rule(Ctx, Display, Price) of
                free ->
                    % A top-up the price table makes free, so a wallet with
                    % no gas can still pay in: free within a hold like any
                    % other chain's, then the senders' backers, then it ends.
                    metric(I, inc, gas_chain_free_roots_total, []),
                    new_chain(C, free, max(Price, 2 * Estimate) - Price, Price, Estimate, false, true),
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

chain_reserve(C = #{ msg := Msg, opts := Opts }, Ctx, Display, Account, Action, Estimate) ->
    % Twice the estimate: a chain that costs more than any before it still
    % runs on its hold. A `Gas-Limit' can ask for more, never for less: past
    % the hold the signer pays anyway. A push from another node holds exactly
    % the units its sender forwarded and signed into it (`forwarded/2'), and
    % nothing past them; one from a node that signs none (an older build)
    % holds one estimate. No tag a process wrote sets what a push holds.
    Forwarded = push(C) andalso forwarded(Msg, Opts),
    case is_integer(Forwarded) of
        true -> clearing_reserve(C, Display, Account, Forwarded, Estimate);
        false -> own_reserve(C, Ctx, Display, Account, Action, Estimate, Forwarded)
    end.

%% A push from another node that signed the units it forwarded: it holds
%% exactly those, from the clearing account this desk keeps for the key that
%% signed it, which only that node's settlements fund (the desk's `c'). Not
%% from any balance of that key's here: the units were paid by the chain's
%% starter at home, and a float of the sending node's operator paying them
%% too is a double payment (paralith-mono LEDGERS_V3.md 12.3, 12.5). Room
%% short of them: `402 gas: awaiting-settlement', retried by the sender
%% until a settlement lands, never refused for good.
%%
%% A settlement is itself such a push, so it cannot wait for room: on a cold
%% pair it would wait for itself. A push that carries the next settlement to
%% this node's desk for the key that signed it pays its own hop out of what it
%% carries: the room it is held against counts its value as credited, so one
%% step admits it, and the desk crediting it is what that room already
%% assumed. Never more than it carries, and only the settlement the desk
%% will take (`settlement_carried/3').
clearing_reserve(C = #{ i := I, l := L, req := Req, mode := Mode, price := Price },
        Display, Account, Units, Estimate) ->
    Used = {L, <<"clrused">>, Account},
    Credited = lib_gas_ledger:desk_get(I, {clr, Account}, 0) + settlement_carried(C, Display, Account),
    Body =
        payment_body(Price, 0, #{
            <<"limit">> => Units,
            <<"estimate">> => Estimate,
            <<"account">> => Display
        }),
    Held =
        Units >= Price andalso
            (lib_gas_ledger:add_upto(I, Used, Units, Credited) orelse
                (Mode =/= enforce andalso lib_gas_ledger:add(I, Used, Units) > 0)),
    case Held of
        true ->
            lib_gas_ledger:add(I, {L, <<"rcvpeer">>, Account}, Units),
            new_chain(C#{ forwarded => Units, clearing => true }, {Display, Account},
                Units - Price, Price, Estimate, false, true),
            {ok, Req};
        false when Units < Price ->
            chain_refuse(C, short_forward,
                Body#{ <<"body">> => <<"Forwarded gas does not cover the write">> });
        false ->
            metric(I, inc, gas_chain_refused_total, [awaiting_settlement, Mode]),
            {error, Body#{
                <<"body">> => <<"Gas awaiting settlement from the sending node">>,
                <<"gas">> => <<"awaiting-settlement">>,
                <<"retry-after">> => integer_to_binary(?SETTLE_RETRY_S),
                <<"room">> => Credited - lib_gas_ledger:get(I, Used, 0),
                <<"needed">> => Units
            }}
    end.

%% The units a push carries to this node's desk as the next settlement of the
%% clearing account of `Account', the key that signed it, else 0. The desk
%% (gas-desk.lua Credit-Notice) credits exactly such a notice: from a token it
%% accepts, `X-Gas-Settle' naming that key, and `X-Gas-Cumulative' less the
%% quantity equal to what was settled for it in that token so far. Any other
%% notice is given back, so it carries nothing here.
settlement_carried(#{ i := I, msg := Msg, opts := Opts, proc := ProcID }, _Display, Account) ->
    Desk = desk_id(Opts),
    Token = hb_maps:get(<<"from-process">>, Msg, undefined, Opts),
    Prices = prices_of(I),
    % Compared as keys: a signer's display form may be its committer URI (an
    % Ed25519 scheduling key's is), and `X-Gas-Settle' names the address.
    case is_binary(Desk) andalso ProcID == Desk andalso is_binary(Token) andalso is_map(Prices)
            andalso action_of(Msg, Opts) == <<"Credit-Notice">>
            andalso key(tag(<<"x-gas-settle">>, Msg, Opts)) == Account of
        false -> 0;
        true ->
            Quantity = positive(tag(<<"quantity">>, Msg, Opts)),
            Cumulative = positive(tag(<<"x-gas-cumulative">>, Msg, Opts)),
            Accepted = maps:is_key(key(Token), maps:get(tokens, Prices, #{})),
            Before = lib_gas_ledger:desk_get(I, {clrin, Account, key(Token)}, 0),
            case Accepted andalso Quantity > 0 andalso Cumulative - Quantity == Before of
                true ->
                    {Num, Den} = rate(Prices, key(Token)),
                    Quantity * Den div Num;
                false -> 0
            end
    end.

%% A whole amount above zero written as a tag, else 0.
positive(V) when is_binary(V) ->
    case catch int(V) of
        N when is_integer(N), N > 0 -> N;
        _ -> 0
    end;
positive(_) -> 0.

own_reserve(C = #{ i := I, l := L, req := Req, msg := Msg, opts := Opts, proc := ProcID,
        price := Price }, Ctx, Display, Account, Action, Estimate, Forwarded) ->
    Limit =
        case push(C) of
            true when is_integer(Forwarded) -> Forwarded;
            true -> max(Price, Estimate);
            false ->
                lists:max([Price, hold_of(C, Estimate) |
                    case gas_limit(Msg, Opts) of
                        undefined -> [];
                        Asked -> [Asked]
                    end])
        end,
    Unpayable = unpayable_nodes(I, L, key(ProcID), Action, Opts),
    Body =
        payment_body(Price, own_balance(Ctx), #{
            <<"held">> => lib_gas_ledger:get(I, {L, <<"held">>, Account}, 0),
            <<"spendable">> => spendable_now(Ctx, Price),
            <<"needed">> => Limit,
            <<"limit">> => Limit,
            <<"estimate">> => Estimate,
            <<"unpayable">> => Unpayable
        }),
    Reserved =
        Unpayable == [] andalso Limit >= Price andalso
            lib_gas_ledger:add_upto(I, {L, <<"held">>, Account}, Limit, spendable(Ctx, Price)),
    Result =
        case {Unpayable, Reserved} of
            {[_ | _], _} ->
                chain_refuse(C, unpayable, Body#{ <<"body">> => <<"Unpayable node">> });
            {_, false} when Limit < Price ->
                % Forwarded less than this write costs here: it cannot run.
                chain_refuse(C, short_forward, Body#{ <<"body">> => <<"Forwarded gas does not cover the write">> });
            {_, false} -> chain_refuse(C, no_funds, Body);
            {_, true} ->
                case pay(Ctx, Price) of
                    {ok, _} ->
                        lib_gas_ledger:sub(I, {L, <<"held">>, Account}, Price),
                        ok;
                    {refused, Reason} ->
                        lib_gas_ledger:sub(I, {L, <<"held">>, Account}, Limit),
                        chain_refuse(C, Reason, Body)
                end
        end,
    case Result of
        {error, _} -> Result;
        _ ->
            % What other nodes forwarded here, by the key that signed it: owed
            % to us by it, as its deposits here already pay (`/chains' peers).
            Result == ok andalso Reserved andalso is_integer(Forwarded) andalso
                lib_gas_ledger:add(I, {L, <<"rcvpeer">>, Account}, Forwarded),
            new_chain(C#{ forwarded => Forwarded }, {Display, Account}, Limit - Price, Price,
                Estimate, Result == ok andalso Reserved, true),
            {ok, Req}
    end.

%% @doc A message one of this node's processes sent: paid from its chain's
%% hold, past it by the chain's payer, else by the sender's backers, else the
%% chain ends here.
chain_hop(C = #{ i := I, l := L, req := Req, msg := Msg, opts := Opts, remote := Remote,
        price := Price }) ->
    From = hb_maps:get(<<"from-process">>, Req, undefined, Opts),
    Parent =
        case {From, catch int(hb_maps:get(<<"from-slot">>, Msg, undefined, Opts))} of
            {F, S} when is_binary(F), is_integer(S) ->
                case lib_gas_chain:slot_chain(I, L, key(F), S) of
                    {ok, CId0, Payer} ->
                        % A chain released while this message waited (idle)
                        % goes on as its payer's, with no hold left -- unless
                        % it ran on units another node forwarded, which
                        % nothing past them may pay.
                        case {lib_gas_ledger:get(I, {L, <<"chain">>, CId0}, undefined), Payer} of
                            {undefined, capped} -> {capped, {F, S}};
                            {undefined, _} -> {ok, new_chain(C, Payer, 0, 0, 0, false, false), {F, S}};
                            _ -> {ok, CId0, {F, S}}
                        end;
                    not_found -> not_found
                end;
            _ -> not_found
        end,
    % A push that leaves draws exactly the units this node's deliverer
    % signed into it (`lib_gas_chain:stamp/4'); one signed before it did
    % (queued across an upgrade) draws the estimate as it was.
    Units =
        case {Remote, Remote andalso forwarded(Msg, Opts)} of
            {true, N} when is_integer(N) -> N;
            {true, _} -> forward_units(C);
            {false, _} -> Price
        end,
    case Parent of
        {capped, _} -> chain_end(C, undefined, Units, exhausted);
        {ok, CId, _} when Remote ->
            case lib_gas_ledger:get(I, {L, <<"chain">>, CId}, undefined) of
                #{ <<"unsigned">> := true } ->
                    % Units cross a node only as a starter signed them: a
                    % chain that arrived with none cannot send any on. Two
                    % nodes that sign none would otherwise bounce a message
                    % between them for ever, each paying the other's hold.
                    chain_end(C, CId, Units, unsigned_forward);
                _ -> hop_on(C, Parent, From, Units)
            end;
        {ok, _, _} -> hop_on(C, Parent, From, Units);
        not_found ->
            % A slot that is of no chain this node knows (computed before
            % chains, or after its chain was released): no payer, so its
            % sender's backers pay from here on.
            metric(I, inc, gas_chain_orphans_total, []),
            case back(C, undefined, From, Units) of
                ok when Remote -> finish_hop(C, undefined, Units, ok);
                ok -> finish_hop(C, new_chain(C, none, 0, 0, 0, false, false), Units, ok);
                ended -> finish_hop(C, undefined, Units, ended)
            end
    end.

%% A hop of a chain this node holds: from its hold, past it from its payer,
%% else from the sender's backers, else the chain ends.
hop_on(C = #{ i := I, l := L, proc := ProcID, remote := Remote, msg := Msg, opts := Opts },
        {ok, CId, {FromP, FromSlot}}, From, Units) ->
    % Past a capped chain's hold, the grants made to the sending process on
    % this node pay (the contract's own backer), then the chain ends
    % (paralith-mono LEDGERS_V3.md 12.3).
    Outcome =
        case draw(C, CId, Units) of
            over -> back(C, CId, From, Units);
            capped -> back(C, CId, From, Units);
            _ -> ok
        end,
    % An entry assigned (or left) is one fewer of its slot's; an ended one is
    % finished by the deliverer (`entry_done'). One that left is remembered
    % for its answers (`answer_of/1'), with what it forwarded, where to and
    % under whose signature.
    Outcome == ok andalso lib_gas_chain:slot_entry(I, L, key(FromP), FromSlot),
    Outcome == ok andalso Remote andalso
        lib_gas_chain:sent(I, L, key(FromP), FromSlot, outbox_key(Msg, Opts), key(ProcID), CId,
            #{ units => Units, node => maps:get(location, C), account => push_signer(C) }),
    finish_hop(C, CId, Units, Outcome).

%% The address of the key that signed a push this node's deliverer sends:
%% the account the node it goes to bills it to (`clearing_reserve/5').
push_signer(#{ msg := Msg, opts := Opts }) ->
    case signature_signers(Msg, Opts) of
        [Signer] -> hb_util:committer_address(Signer);
        _ -> undefined
    end.

finish_hop(C = #{ req := Req }, CId, Units, ok) ->
    hop_allowed(C, CId, Units),
    {ok, Req};
finish_hop(C, CId, Units, ended) -> chain_end(C, CId, Units, exhausted).

%% @doc A push that answers a hop this node sent: from the process that hop
%% went to, back to the process whose slot sent it, naming that slot in a
%% `gas-origin' its signature commits (`lib_gas_chain:stamp/4'). It runs
%% after the scheduler admitted the push (`dev_scheduler_admission': a
%% verified sender's entry recomputed, a trusted one's signer checked), so a
%% refused one draws nothing. `{ok, CId, Payer}' of the chain that slot was
%% of (`lib_gas_chain:answered/7', by the hop's slot and outbox key, which
%% `gas-origin-key' names); `taken' when another message already
%% answered that hop (one hop, one answer: it is then a push like any other,
%% holding what it forwarded, which for an answer is nothing, so it is
%% refused for good); `not_found' when no hop of that slot to that process is
%% held here.
answer_of(C = #{ i := I, l := L, msg := Msg, opts := Opts, proc := ProcID, akey := AKey }) ->
    Sender = hb_maps:get(<<"from-process">>, Msg, undefined, Opts),
    case push(C) andalso is_binary(Sender) andalso signed_int(<<"gasorigin">>, Msg, Opts) of
        Slot when is_integer(Slot) ->
            HopKey =
                case signed_value(<<"gasoriginkey">>, Msg, Opts) of
                    undefined -> undefined;
                    V -> hb_util:bin(V)
                end,
            case lib_gas_chain:answered(I, L, key(ProcID), Slot, HopKey, key(Sender), AKey) of
                {ok, CId, _Payer} = Found ->
                    % What the hop's node did not use of what it forwarded
                    % comes back to whoever paid it here, once per hop.
                    case lib_gas_chain:refunded(I, L, key(ProcID), Slot, HopKey,
                            signed_int(<<"gasrefund">>, Msg, Opts), key(Sender)) of
                        {ok, Units, Account, Clearing} ->
                            lib_gas_chain:give_back(I, L, CId, Account, Clearing, Units);
                        none -> ok
                    end,
                    Found;
                Other -> Other
            end;
        _ -> none
    end.

%% An answer is a hop of the chain that sent what it answers, drawn as one
%% (`hop_on/4'): from the chain's hold, past it from its payer, else from the
%% process's backers, else the chain ends here. No node's float pays it. A
%% chain released while the answer was on its way goes on as its payer's; a
%% capped one (itself started by another node's push) has nothing past what
%% was forwarded to it.
chain_answer(C = #{ i := I, l := L, proc := ProcID, price := Price }, CId0, Payer) ->
    Chain =
        case {lib_gas_ledger:get(I, {L, <<"chain">>, CId0}, undefined), Payer} of
            {undefined, capped} -> capped;
            {undefined, _} -> new_chain(C, Payer, 0, 0, 0, false, false);
            _ ->
                lib_gas_chain:fly(I, L, CId0, 1),
                CId0
        end,
    case Chain of
        capped -> chain_end(C, undefined, Price, exhausted);
        CId ->
            Outcome =
                case draw(C, CId, Price) of
                    over -> back(C, CId, ProcID, Price);
                    capped -> ended;
                    _ -> ok
                end,
            case finish_hop(C, CId, Price, Outcome) of
                {error, _} = Ended ->
                    % Not assigned: it is no longer in flight.
                    lib_gas_chain:fly(I, L, CId, -1),
                    Ended;
                Allowed -> Allowed
            end
    end.

%% Draw `Units' for a hop of chain `CId': from its hold, and past the hold
%% from its payer (`overrun/3'). `paid', `free', or `over' when neither
%% covers it.
draw(_C, _CId, 0) -> paid;
draw(C = #{ i := I, l := L }, CId, Units) ->
    case lib_gas_ledger:get(I, {L, <<"chain">>, CId}, undefined) of
        #{ <<"payer">> := <<"free">> } ->
            % Free within its hold, and counted: a free chain's cost is still
            % its estimate. Past it, nobody pays for it but backers.
            case lib_gas_ledger:take(I, {L, <<"cleft">>, CId}, Units, 0) of
                true ->
                    lib_gas_ledger:add(I, {L, <<"cdrawn">>, CId}, Units),
                    free;
                false -> over
            end;
        #{ <<"clearing">> := true } ->
            % Held from a clearing account: the hold, and nothing past it.
            case lib_gas_ledger:take(I, {L, <<"cleft">>, CId}, Units, 0) of
                true ->
                    lib_gas_ledger:add(I, {L, <<"cdrawn">>, CId}, Units),
                    metric(I, inc, gas_chain_units_total, [drawn], Units),
                    paid;
                false -> capped
            end;
        Info = #{ <<"payer">> := Display, <<"account">> := Account, <<"reserved">> := Reserved }
                when is_binary(Account) ->
            Ctx = payer_ctx(C, Display, Account),
            Held =
                lib_gas_ledger:take(I, {L, <<"cleft">>, CId}, Units, 0) andalso
                    case pay(Ctx, Units) of
                        {ok, _} ->
                            Reserved andalso lib_gas_ledger:sub(I, {L, <<"held">>, Account}, Units),
                            true;
                        {refused, _} ->
                            lib_gas_ledger:add(I, {L, <<"cleft">>, CId}, Units),
                            false
                    end,
            % Past the hold: what is left of it is the payer's again, and the
            % hop is paid from what the payer has unheld.
            Capped = maps:get(<<"capped">>, Info, false) == true,
            case Held orelse (not Capped andalso
                    give_back(C, CId, Account, Reserved) andalso overrun(Ctx, CId, Units)) of
                true ->
                    lib_gas_ledger:add(I, {L, <<"cdrawn">>, CId}, Units),
                    metric(I, inc, gas_chain_units_total, [drawn], Units),
                    paid;
                false when Capped -> capped;
                false -> over
            end;
        _ -> over
    end.

%% What is left of a chain's hold (less than a hop) goes back to its payer.
give_back(#{ i := I, l := L }, CId, Account, Reserved) ->
    Rest = lib_gas_ledger:get(I, {L, <<"cleft">>, CId}, 0),
    case is_integer(Rest) andalso Rest > 0 andalso lib_gas_ledger:take(I, {L, <<"cleft">>, CId}, Rest, 0) of
        true -> Reserved andalso lib_gas_ledger:sub(I, {L, <<"held">>, Account}, Rest);
        false -> ok
    end,
    true.

%% Past the hold, the chain's payer pays from what it has that no chain of
%% its holds (its balance, the grants made to it, its welcome writes left):
%% the hop holds its units on top of the payer's holds, so a payer is never
%% drawn below what its other chains reserved, and never below zero. At
%% zero, the sender's backers pay (`back/4').
overrun(Ctx = #{ i := I, l := L, account := Account }, CId, Units) ->
    Held = {L, <<"held">>, Account},
    case lib_gas_ledger:add_upto(I, Held, Units, spendable(Ctx, Units)) of
        false -> false;
        true ->
            Paid = element(1, pay(Ctx, Units)) == ok,
            lib_gas_ledger:sub(I, Held, Units),
            case Paid of
                true ->
                    lib_gas_ledger:add(I, {L, <<"cover">>, CId}, Units),
                    metric(I, inc, gas_chain_units_total, [overrun], Units),
                    true;
                false -> false
            end
    end.

%% The context a chain's payer pays a hop in: it may spend a welcome grant
%% it already has, never be given one.
payer_ctx(#{ i := I, l := L, proc := ProcID, msg := Msg, opts := Opts }, Display, Account) ->
    (context(I, L,
        #{ class => <<"write">>, target => key(ProcID), process => ProcID, msg => Msg,
            special => none, payers => [] },
        #{}, Opts))#{ account => Account, display => Display, welcome => spend }.

%% Past what the payer covers: the grants made to the sending process pay,
%% or the chain ends.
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
            CId =/= undefined andalso lib_gas_ledger:add(I, {L, <<"cbacked">>, CId}, Units),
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
hop_allowed(C = #{ i := I, l := L, remote := true, location := Loc }, CId, Units) ->
    is_binary(Loc) andalso lib_gas_ledger:add(I, {L, <<"cfwd">>, CId, Loc}, Units),
    % What this node forwarded to each peer, and under which key: owed to it
    % (`/settlement'), paid by its chains' starters here.
    Signer = null_if(push_signer(C)),
    Forwarded = is_binary(Loc) andalso Units > 0,
    Forwarded andalso lib_gas_ledger:add(I, {L, <<"fwdpeer">>, Loc}, Units),
    Forwarded andalso lib_gas_ledger:add(I, {L, <<"fwdsign">>, Loc, Signer}, Units),
    Forwarded andalso settled_out(C, Loc, Signer, Units),
    metric(I, inc, gas_chain_units_total, [forwarded], Units),
    % It stays in flight until it lands there or ends for good: the chain
    % parks, never releases, while the node it went to makes it wait
    % (`lib_gas_chain:entry_finished/5').
    Info = lib_gas_ledger:get(I, {L, <<"chain">>, CId}, #{}),
    case maps:get(depart, C, false) of
        false -> lib_gas_chain:fly(I, L, CId, -1);
        Depart ->
            lib_gas_ledger:put(I, Depart, #{
                <<"chain">> => CId, <<"at">> => now_ms(), <<"units">> => Units,
                <<"node">> => null_if(Loc), <<"signer">> => Signer,
                <<"account">> => maps:get(<<"account">>, Info, null),
                <<"clearing">> => maps:get(<<"clearing">>, Info, false) == true
            })
    end;
hop_allowed(#{ i := I, l := L, proc := ProcID, akey := AKey }, CId, _Units) ->
    lib_gas_chain:touch(I, L, CId),
    lib_gas_chain:pend(I, L, key(ProcID), AKey, CId).

%% The chain ends at this message, never silently: a warning names the
%% process, the sender, the chain's payer and the units nobody covered. In
%% enforce it is not assigned: a 402 whose `gas' the deliverer reads as
%% terminal. Otherwise (shadow) it goes on, and what it and the rest of the
%% chain cost past this point is counted (`cbeyond'), so the readout and the
%% estimate see the chain's whole cost and where it would have stopped.
chain_end(C = #{ i := I, l := L, mode := Mode, req := Req, proc := ProcID, opts := Opts },
        CId, Units, Reason) ->
    metric(I, inc, gas_chain_ended_total, [Reason, Mode]),
    Info =
        case CId of
            undefined -> undefined;
            _ -> lib_gas_ledger:get(I, {L, <<"chain">>, CId}, undefined)
        end,
    Event =
        {gas_chain_ended,
            {reason, Reason},
            {mode, Mode},
            {process, ProcID},
            {sender, hb_maps:get(<<"from-process">>, Req, undefined, Opts)},
            {payer, case Info of #{ <<"payer">> := P } -> P; _ -> null end},
            {units, Units},
            {chain, CId}},
    case Mode of
        enforce -> ?event(warning, Event);
        _ -> ?event(gas_ledger, Event)
    end,
    case Info of
        #{ <<"ended">> := null } ->
            lib_gas_ledger:put(I, {L, <<"chain">>, CId},
                Info#{ <<"ended">> => atom_to_binary(Reason), <<"ended-at">> => ProcID });
        _ -> ok
    end,
    % What the chain wanted past where it stopped is part of what it costs, so
    % the estimate learns it: in shadow every hop past the end, in enforce the
    % one that ended it (a forward to another node included).
    CId =/= undefined andalso Units > 0
        andalso lib_gas_ledger:add(I, {L, <<"cbeyond">>, CId}, Units),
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

chain_refuse(C = #{ i := I, mode := Mode }, Reason, Body) ->
    metric(I, inc, gas_chain_refused_total, [Reason, Mode]),
    case Mode of
        % A push from another node that cannot be paid is refused for good:
        % its deliverer finishes it (`gas', terminal) instead of retrying.
        enforce ->
            case push(C) of
                true -> {error, Body#{ <<"gas">> => <<"exhausted">> }};
                false -> {error, Body}
            end;
        _ -> continue
    end.

%% A message another node's deliverer pushed here: it names the process
%% that sent it.
push(#{ msg := Msg, opts := Opts }) ->
    hb_maps:get(<<"from-process">>, Msg, undefined, Opts) =/= undefined;
push(_) -> false.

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

%% A chain's rows, durable and with binary keys, integers, binaries and
%% booleans only (`lib_gas_chain'): its payer (`{Display, Account}', `free',
%% or `none' for a chain whose root this node never saw), its hold and what
%% it has drawn, and what of it is in flight. A chain that does not begin at
%% its root here (`Root' false: an orphan, or a chain released while one of
%% its messages waited) teaches no estimate.
new_chain(C = #{ i := I, l := L, proc := ProcID, msg := Msg, opts := Opts, akey := AKey,
        remote := Remote, class := Class }, Payer, Left, Drawn, Estimate, Reserved, Root) ->
    CId = lib_gas_chain:new_id(),
    {Name, Account} =
        case Payer of
            {Display, Acc} -> {Display, Acc};
            free -> {<<"free">>, null};
            none -> {null, null}
        end,
    lib_gas_ledger:put(I, {L, <<"chain">>, CId},
        #{
            <<"payer">> => Name,
            <<"account">> => Account,
            <<"process">> => element(1, estimate_key(C)),
            <<"display">> => estimate_name(C),
            <<"action">> => element(2, estimate_key(C)),
            <<"estimate">> => Estimate,
            <<"limit">> => Left + Drawn,
            <<"reserved">> => Reserved == true,
            <<"orphan">> => not Root,
            <<"class">> => Class,
            % A push another node forwarded units with: nothing past them pays.
            <<"capped">> => Root andalso push(C),
            % And held them from the clearing account of the key that signed
            % it (`clearing_reserve/5'): its hold is drawn, never its payer.
            <<"clearing">> => Root andalso maps:get(clearing, C, false) == true,
            % A push whose sender signed no units forwarded (a node that
            % does not, an older build): it may run here on its hold, but
            % nothing it sends may leave this node (`chain_hop/1').
            <<"unsigned">> => Root andalso push(C) andalso
                not is_integer(maps:get(forwarded, C, undefined)),
            % Where such a push came from: its answers go home
            % (`lib_gas_chain:stamp/4').
            <<"origin">> => origin(Root, C, <<"from-process">>),
            <<"origin-slot">> => origin(Root, C, <<"from-slot">>),
            <<"origin-key">> => origin(Root, C, <<"from-outbox-key">>),
            <<"started">> => now_ms(),
            <<"ended">> => null,
            <<"ended-at">> => null
        }),
    lib_gas_ledger:put(I, {L, <<"cleft">>, CId}, Left),
    lib_gas_ledger:put(I, {L, <<"cdrawn">>, CId}, Drawn),
    lib_gas_ledger:put(I, {L, <<"cfly">>, CId}, 1),
    lib_gas_chain:touch(I, L, CId),
    Remote orelse lib_gas_chain:pend(I, L, key(ProcID), AKey, CId),
    Drawn > 0 andalso metric(I, inc, gas_chain_units_total, [drawn], Drawn),
    CId.

%% Twice the estimate; a spawn's, once (`chain_start/1').
hold_of(#{ class := <<"spawn">> }, Estimate) -> Estimate;
hold_of(_C, Estimate) -> 2 * Estimate.

%% @doc What a chain's cost is learned under, and estimated by: its process
%% and `Action'; a spawn, by the module it spawns and `spawn', so the real
%% cost of a spawn and its first slot is learned across every spawn of that
%% module, not lost with each new process id (paralith-mono LEDGERS_V3.md
%% 12.8 c).
estimate_key(#{ class := <<"spawn">>, proc := ProcID } = C) ->
    case spawn_module(C) of
        undefined -> {key(ProcID), <<"spawn">>};
        Module -> {key(Module), <<"spawn">>}
    end;
estimate_key(#{ proc := ProcID, msg := Msg, opts := Opts }) ->
    {key(ProcID), chain_action(action_of(Msg, Opts))}.

estimate_name(#{ class := <<"spawn">>, proc := ProcID } = C) ->
    case spawn_module(C) of
        undefined -> ProcID;
        Module -> Module
    end;
estimate_name(#{ proc := ProcID }) -> ProcID.

spawn_module(#{ msg := Msg, opts := Opts }) ->
    case hb_maps:get(<<"module">>, Msg, undefined, Opts) of
        M when is_binary(M), M =/= <<>> -> M;
        _ -> undefined
    end.

%% The process, or slot, a push that starts a chain came from; else null.
origin(true, C = #{ msg := Msg, opts := Opts }, Key) ->
    case {push(C), Key, hb_maps:get(Key, Msg, undefined, Opts)} of
        {true, <<"from-process">>, P} when is_binary(P) -> P;
        {true, <<"from-slot">>, S} when S =/= undefined ->
            case catch int(S) of
                N when is_integer(N) -> N;
                _ -> null
            end;
        {true, <<"from-outbox-key">>, K} when K =/= undefined -> hb_util:bin(K);
        _ -> null
    end;
origin(false, _C, _Key) -> null.

%% The outbox key of the entry a delivery carries, as a binary; else undefined.
outbox_key(Msg, Opts) ->
    case hb_maps:get(<<"from-outbox-key">>, Msg, undefined, Opts) of
        undefined -> undefined;
        K -> hb_util:bin(K)
    end.

%% @doc The estimate for a `(process, Action)': a high percentile of what its
%% chains cost, one sample per payer (`lib_gas_chain:estimate/4'), and never
%% less than one write. An `Action' never
%% measured is estimated at the most any chain of its process cost
%% (`estmax'), and for a process never measured at `gas_chain_default_writes'
%% writes (default 20): a chain of unknown cost never holds a single write.
estimate_units(I, L, P, A, Price, Opts) ->
    Now = now_ms(),
    Learned =
        case lib_gas_chain:estimate(I, L, P, chain_action(A)) of
            undefined ->
                case lib_gas_ledger:get(I, {L, <<"estmax">>, P}, undefined) of
                    undefined ->
                        nonneg(hb_opts:get(gas_chain_default_writes, ?CHAIN_DEFAULT_WRITES, Opts))
                            * write_price(I, P);
                    Max -> lib_gas_chain:decayed(Max, Now)
                end;
            Est -> Est
        end,
    max(Price, Learned).

write_price(I, P) ->
    case prices_of(I) of
        undefined -> 0;
        Prices -> class_price(Prices, <<"write">>, P)
    end.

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
%% What a payer can reserve now: what it can spend, less what its chains
%% already hold.
spendable_now(Ctx = #{ i := I, l := L, account := Acc }, Price) ->
    max(0, spendable(Ctx, Price) - lib_gas_ledger:get(I, {L, <<"held">>, Acc}, 0)).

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

peer_base(Location) -> lib_gas_chain:peer_base(Location).

peer_status(I, Loc, Opts) -> lib_gas_chain:peer_status(I, Loc, Opts).

%% @doc The units a hop to its location takes with it, for a push its
%% deliverer did not stamp (`lib_gas_chain:forward_units/6').
forward_units(#{ i := I, location := Loc, proc := ProcID, msg := Msg, opts := Opts, price := Price }) ->
    lib_gas_chain:forward_units(I, Loc, key(ProcID), chain_action(action_of(Msg, Opts)), Price, Opts).

%% @doc The units a push carries from the node that sent it (`gas-forward',
%% `lib_gas_chain:stamp/4'), if a signature on it commits them; else
%% `undefined'.
forwarded(Msg, Opts) -> signed_int(<<"gasforward">>, Msg, Opts).

%% The non-negative integer under the key whose normalised name is `Name', if
%% a signature on `Msg' commits that key; else `undefined'.
signed_int(Name, Msg, Opts) ->
    case catch int(signed_value(Name, Msg, Opts)) of
        N when is_integer(N), N >= 0 -> N;
        _ -> undefined
    end.

%% The value under the key whose normalised name is `Name', if a signature on
%% `Msg' commits that key; else `undefined'.
signed_value(Name, Msg, Opts) when is_map(Msg) ->
    case [K || K <- maps:keys(Msg), is_binary(K), norm_name(K) == Name] of
        [K] ->
            Comms =
                case hb_maps:get(<<"commitments">>, Msg, #{}, Opts) of
                    C when is_map(C) -> hb_cache:ensure_all_loaded(C, Opts);
                    _ -> #{}
                end,
            IDs = [ID || {ID, Comm} <- maps:to_list(Comms), is_signature(Comm)],
            Signed = [string:lowercase(X) || X <- signed_keys(Msg, IDs, Opts), is_binary(X)],
            case IDs =/= [] andalso lists:member(string:lowercase(K), Signed) of
                true -> hb_maps:get(K, Msg, undefined, Opts);
                false -> undefined
            end;
        _ -> undefined
    end;
signed_value(_, _, _) -> undefined.

unpayable_nodes(I, L, P, A, Opts) ->
    [
        N
    ||
        N <- lib_gas_ledger:get(I, {L, <<"estnodes">>, P, chain_action(A)}, []),
        peer_status(I, N, Opts) == unpayable
    ].

%%% Read endpoints

%% @doc `GET /~gas-ledger@1.0/estimate?process=<pid>&action=<A>': what a chain
%% of that `Action' to that process is estimated to cost, what a write of it
%% holds by default (twice that), and the nodes its chains reach. Signs
%% nothing.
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
    Estimate = estimate_units(I, L, key(Process), Action, Price, Opts),
    json(#{
        <<"process">> => Process,
        <<"action">> => chain_action(Action),
        <<"price">> => Price,
        <<"estimate">> => Estimate,
        % What a write of it holds with no `Gas-Limit' (`chain_reserve').
        <<"hold">> => max(Price, 2 * Estimate),
        <<"nodes">> => lib_gas_ledger:get(I, {L, <<"estnodes">>, key(Process), chain_action(Action)}, []),
        <<"unpayable">> => unpayable_nodes(I, L, key(Process), Action, Opts),
        <<"mode">> => atom_to_binary(chain_mode(Opts))
    }).

%% @doc `GET /~gas-ledger@1.0/chains?n=100': the accuracy readout. The last
%% released chains (newest first; `payer' or `process' filters them), and per
%% `(process, Action)': chains, their mean and largest cost, the estimate in
%% force, and how many ran past their hold or ended.
chains(_Base, #{ <<"in-flight">> := <<"process">> }, Opts) ->
    % `?in-flight=process': the chains in flight, by the process each began
    % at, the most first: how many, how many parked, and what they still
    % hold from their payers. A walk of every chain, so it is answered from
    % a copy at most `?INFLIGHT_CACHE_MS' old, and one caller walks at a time.
    I = instance(Opts),
    json(in_flight_by_process(I, chain_ledger(Opts)));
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
        <<"peers">> =>
            #{
                <<"forwarded">> =>
                    maps:from_list(lib_gas_ledger:select(I,
                        [{{{L, <<"fwdpeer">>, '$1'}, '$2'}, [], [{{'$1', '$2'}}]}])),
                <<"received">> =>
                    maps:from_list(lib_gas_ledger:select(I,
                        [{{{L, <<"rcvpeer">>, '$1'}, '$2'}, [], [{{'$1', '$2'}}]}]))
            },
        <<"in-flight">> =>
            length(lib_gas_ledger:select(I, [{{{L, <<"chain">>, '_'}, '_'}, [], [true]}])),
        <<"recent">> => lists:sublist(lists:filter(Filter, lib_gas_chain:recent(I, L)), N),
        <<"by-action">> => rollup(I, L)
    }).

%% @doc What this node owes the nodes it forwards gas to, and what the nodes
%% that forward gas here have paid in (`lib_gas_chain:settlement/2'). The
%% desk's settlement sender pays each peer `owed' less what it already sent,
%% naming the peer's account (`GasSettle') and `owed' (`Cumulative'); at
%% once for a peer that is `waiting', else on its period.
settlement(_Base, _Req, Opts) ->
    I = instance(Opts),
    L = chain_ledger(Opts),
    View = #{ <<"owed">> := Owed } = lib_gas_chain:settlement(I, L),
    json(View#{ <<"owed">> => [ Row#{ <<"cumulative">> => cumulative(I, L, prices_of(I), Row) }
        || Row <- Owed ] }).

%% The `X-Gas-Cumulative' a settlement to a peer names, in each token this
%% node's desk takes (gas-desk.lua `Gas.Settle', paralith-mono LEDGERS_V3.md
%% 22.4). A settlement is itself a hop to that peer, paid from the clearing
%% room it fills (`clearing_reserve/5'), so it is owed like any other: to
%% leave no tail, it prepays itself. While what is owed is no more than what
%% was already settled out in a token, the cumulative is that settled total
%% (nothing new is due); past it, what is owed plus one settlement hop: twice
%% the write price, or the most a settlement hop to that peer has forwarded,
%% whichever is more. The hop then lands within what it prepaid, and a hop
%% larger than any before is caught up by the next round, after which the
%% allowance covers it.
cumulative(I, L, Prices, #{ <<"node">> := Node, <<"account">> := Account, <<"owed">> := Owed }) ->
    Allowance = max(2 * write_price(Prices), lib_gas_ledger:get(I, {L, <<"sethop">>, Node}, 0)),
    maps:from_list([ {token_name(Prices, T), due(I, L, Node, Account, T, Num, Den, max(Owed, 0), Allowance)}
        || T <- tokens(Prices), {Num, Den} <- [rate(Prices, T)] ]).

due(I, L, Node, Account, T, Num, Den, Owed, Allowance) ->
    Settled = lib_gas_ledger:get(I, {L, <<"setout">>, Node, Account, T}, 0),
    case ceil_div(Owed * Num, Den) =< Settled of
        true -> Settled;
        false -> ceil_div((Owed + Allowance) * Num, Den)
    end.

write_price(undefined) -> 0;
write_price(Prices) -> class_price(Prices, <<"write">>, undefined).

%% A hop to `Loc' that is this node's desk settling with that peer's (the
%% token's Credit-Notice of a `Gas.Settle' transfer: `Sender' this node's
%% desk, `X-Gas-Settle' the key that signs it): what it settled through, per
%% peer, key and token, and the most such a hop forwarded, per peer.
settled_out(#{ i := I, l := L, msg := Msg, opts := Opts }, Loc, Signer, Units) ->
    Desk = desk_id(Opts),
    Token = hb_maps:get(<<"from-process">>, Msg, undefined, Opts),
    Settles = is_binary(Desk) andalso is_binary(Signer) andalso is_binary(Token)
        andalso action_of(Msg, Opts) == <<"Credit-Notice">>
        andalso tag(<<"sender">>, Msg, Opts) == Desk
        andalso key(tag(<<"x-gas-settle">>, Msg, Opts)) == key(Signer),
    case Settles andalso positive(tag(<<"x-gas-cumulative">>, Msg, Opts)) of
        Cumulative when is_integer(Cumulative), Cumulative > 0 ->
            Out = {L, <<"setout">>, Loc, Signer, key(Token)},
            lib_gas_ledger:put(I, Out, max(Cumulative, lib_gas_ledger:get(I, Out, 0))),
            Hop = {L, <<"sethop">>, Loc},
            lib_gas_ledger:put(I, Hop, max(Units, lib_gas_ledger:get(I, Hop, 0)));
        _ -> ok
    end.

%% Most chains first.
-define(INFLIGHT_CACHE_MS, 300000).
-define(INFLIGHT_TOP, 30).

in_flight_by_process(I, L) ->
    Now = now_ms(),
    case lib_gas_ledger:cache_get(I, inflight_by_process) of
        {ok, {At, View}} when Now - At < ?INFLIGHT_CACHE_MS -> View;
        Cached ->
            case lib_gas_ledger:cache_insert_new(I, inflight_walk, true, 120000) of
                false ->
                    case Cached of
                        {ok, {_, Last}} -> Last;
                        _ -> #{ <<"walking">> => true }
                    end;
                true ->
                    View = walk_in_flight(I, L, Now),
                    lib_gas_ledger:cache_put(I, inflight_by_process, {Now, View}),
                    lib_gas_ledger:cache_delete(I, inflight_walk),
                    View
            end
    end.

walk_in_flight(I, L, Now) ->
    Spec = [{{{L, <<"chain">>, '$1'}, '$2'}, [], [{{'$1', '$2'}}]}],
    Acc = walk_chains(I, L, Spec, #{}),
    Rows =
        lists:sublist(
            lists:reverse(lists:keysort(2,
                [{P, N, Parked, Held} || {P, {N, Parked, Held}} <- maps:to_list(Acc)])),
            ?INFLIGHT_TOP),
    #{
        <<"at">> => Now,
        <<"chains">> => lists:sum([N || {N, _, _} <- maps:values(Acc)]),
        <<"held">> => lists:sum([H || {_, _, H} <- maps:values(Acc)]),
        <<"processes">> =>
            [#{ <<"process">> => P, <<"chains">> => N, <<"parked">> => Parked, <<"held">> => Held }
                || {P, N, Parked, Held} <- Rows]
    }.

walk_chains(I, L, Start, Acc) ->
    {Rows, Next} = lib_gas_ledger:select(I, Start, 10000),
    Acc2 =
        lists:foldl(
            fun({CId, Info}, A) ->
                P = maps:get(<<"display">>, Info, maps:get(<<"process">>, Info, null)),
                Parked = lib_gas_ledger:get(I, {L, <<"cpark">>, CId}, undefined) =/= undefined,
                Held =
                    case maps:get(<<"reserved">>, Info, false) of
                        true ->
                            case lib_gas_ledger:get(I, {L, <<"cleft">>, CId}, 0) of
                                H when is_integer(H) -> H;
                                _ -> 0
                            end;
                        _ -> 0
                    end,
                {N0, K0, H0} = maps:get(P, A, {0, 0, 0}),
                A#{ P => {N0 + 1, K0 + (case Parked of true -> 1; false -> 0 end), H0 + Held} }
            end,
            Acc,
            Rows),
    case Next of
        done -> Acc2;
        Cont -> walk_chains(I, L, {continue, Cont}, Acc2)
    end.

rollup(I, L) ->
    Keys = lib_gas_ledger:select(I, [{{{L, <<"acc">>, '$1', '$2', <<"chains">>}, '_'}, [], [{{'$1', '$2'}}]}]),
    Rows = [rollup_row(I, L, P, A) || {P, A} <- Keys],
    lists:sort(fun(X, Y) -> maps:get(<<"chains">>, X) >= maps:get(<<"chains">>, Y) end, Rows).

rollup_row(I, L, P, A) ->
    Get = fun(F) -> lib_gas_ledger:get(I, {L, <<"acc">>, P, A, F}, 0) end,
    Chains = Get(<<"chains">>),
    Est = case lib_gas_chain:estimate(I, L, P, A) of undefined -> 0; E -> E end,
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
        <<"welcome">> => welcome_view(I, L, Prices, Raw, Acc, Opts),
        <<"grants-received">> => Grants,
        <<"today">> => #{ <<"writes">> => TodayWrites, <<"spent">> => TodaySpent },
        <<"mode">> => atom_to_binary(Mode),
        <<"prices-version">> => prices_version(Prices),
        <<"chain">> => account_chains(I, Acc, Opts)
    }).

%% An account's welcome writes: granted, and left. A wallet the node has
%% never seen (no deposit, nothing spent, no welcome row) is shown what its
%% first write would be granted, `prospective': the whole grant, or with a
%% `needs-key' only once one of its processes publishes the wallet's key,
%% resolved as admission resolves it then (`key_published/3'); and the
%% welcome grants the node has left this hour. Admission reads none of this.
welcome_view(I, L, Prices, Raw, Acc, Opts) ->
    Row = lib_gas_ledger:get(I, {L, welcome, Acc}, undefined),
    Ctx = #{ i => I, l => L, account => Acc, display => Raw, opts => Opts, prices => Prices },
    case {Row, Prices} of
        {undefined, #{ welcome := W = #{ writes := Writes } }} when Writes > 0 ->
            case seen(Ctx) of
                true -> #{ <<"granted">> => 0, <<"left">> => 0 };
                false ->
                    Keyed =
                        case maps:get(needs_key, W) of
                            undefined -> true;
                            {_, IDs, Template, _} -> key_published(Ctx, IDs, Template)
                        end,
                    #{
                        <<"granted">> => 0,
                        <<"left">> => case Keyed of true -> Writes; false -> 0 end,
                        <<"prospective">> => true,
                        <<"hour-left">> =>
                            max(0, maps:get(per_node_hour, W)
                                - lib_gas_ledger:get(I, {L, nodehour, hour()}, 0))
                    }
            end;
        _ ->
            #{
                <<"granted">> => lib_gas_ledger:get(I, {L, welcome_granted, Acc}, 0),
                <<"left">> => case Row of N when is_integer(N) -> N; _ -> 0 end
            }
    end.

%% An account's chains: what its chains in flight hold, what the grants made
%% to it (as a process) paid past other chains' holds, and its recent chains
%% that ended.
account_chains(I, Acc, Opts) ->
    L = chain_ledger(Opts),
    #{
        <<"mode">> => atom_to_binary(chain_mode(Opts)),
        <<"held">> => lib_gas_ledger:get(I, {L, <<"held">>, Acc}, 0),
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

%% @doc `GET /~gas-ledger@1.0/prices': the table in force, each token with
%% the root its lane names (`lib_gas_chain:with_roots/3').
prices(_Base, _Req, Opts) ->
    I = instance(Opts),
    json(#{
        <<"prices">> => lib_gas_chain:with_roots(I, lib_gas_ledger:desk_get(I, prices_raw, null), Opts),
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
        {_, #{ control := true, class := Class, target := Target }} ->
            % Its signer's own commitment authorises it, whatever path it was
            % posted to: that signer pays, as for a write. No single signer,
            % no payer, and the request is refused (`no_payer/1').
            Price =
                case Class == <<"root">> andalso lib_gas_chain:root_price(I, Opts) of
                    N when is_integer(N) -> N;
                    _ -> class_price(Prices, <<"write">>, Target)
                end,
            {Price,
                Quote0#{ payers => signature_payers(Request, Opts), special => none }};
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
    {class_price(Prices, Class, Target), Quote#{ special => none }}.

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

class_price(Prices, Class, Target) -> lib_gas_chain:class_price(Prices, Class, Target).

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
    case Method == <<"POST">> andalso control(hb_maps:get(<<"path">>, Request, <<"/">>, Opts)) of
        false -> #{ class => Class, target => Target, msg => Msg };
        Replay ->
            #{ class => control_class(hb_maps:get(<<"path">>, Request, <<"/">>, Opts), Msg, Opts),
                target => <<>>, msg => Request, control => true, replay => Replay }
    end;
classify(_, _) ->
    #{ class => <<"read">>, target => <<>>, msg => #{} }.

%% @doc A control's class: `root' for the endorsement of a root operation a
%% holder authored (`?HOLDER_ROOT_ACTIONS'), its item posted as the request
%% or its `certificate'; `write' for anything else.
control_class(Path, Msg, Opts) ->
    case [string:lowercase(S) || S <- read_segments(Path)] of
        [<<"~bridge-attestor@1.0">>, <<"root-endorse">> | _] ->
            Item =
                case hb_maps:get(<<"certificate">>, Msg, undefined, Opts) of
                    Cert when is_map(Cert) -> Cert;
                    _ -> Msg
                end,
            case action_of(Item, Opts) of
                A when is_binary(A) ->
                    case lists:member(string:lowercase(A), ?HOLDER_ROOT_ACTIONS) of
                        true -> <<"root">>;
                        false -> <<"write">>
                    end;
                _ -> <<"write">>
            end;
        _ -> <<"write">>
    end.

%% The class a signed write is priced at: the desk's `actions' map names it
%% by the process and `Action' (a ledger's via-root move: `root'), else the
%% write's own class. A write priced `root' while no root price is known is
%% refused for now (503), never undercharged.
action_priced(C = #{ i := I, prices := Prices, proc := ProcID, msg := Msg, opts := Opts,
        class := <<"write">> }) ->
    Actions = maps:get(actions, Prices, #{}),
    Class =
        case {maps:get(key(ProcID), Actions, undefined), action_of(Msg, Opts)} of
            {#{} = ByAction, A} when is_binary(A) -> maps:get(A, ByAction, undefined);
            _ -> undefined
        end,
    case Class of
        undefined -> C;
        <<"root">> ->
            case lib_gas_chain:root_price(I, Opts) of
                N when is_integer(N) -> C#{ price => N, priced => <<"root">> };
                undefined -> C#{ price => undefined }
            end;
        Other -> C#{ price => class_price(Prices, Other, key(ProcID)), priced => Other }
    end;
action_priced(C) -> C.

%% @doc Whether a path is a signed control's (`?CONTROLS'): its first two
%% segments, without a query, compared without case.
control(Path) ->
    case [string:lowercase(S) || S <- read_segments(Path)] of
        [Device, Key | _] ->
            case lists:keyfind([Device, Key], 1, ?CONTROLS) of
                {_, Replay} -> Replay;
                false -> false
            end;
        _ -> false
    end.

%% @doc A signed message is charged as a control at most once: its ID is kept
%% in a durable row. A `once' control claims it at admission, when its signer
%% is found able to pay, so a replay -- at its route or another -- is refused
%% (409) before its handler runs, and costs nothing; a `once' control whose
%% result was not a success gives its claim back (`price/3'), to be sent
%% again. A `served' control, whose handler gives the same answer again and
%% changes nothing, takes the row when it is charged (`charge_control/2'); a
%% replay of it is admitted and answered, and not charged. Only in `enforce':
%% `shadow' never refuses.
claim_control(I, enforce, #{ control := true, replay := once }, Request, Opts) ->
    case lib_gas_ledger:insert_new(I, {control_key(Request, Opts), now_ms()}) of
        true -> ok;
        false -> applied
    end;
claim_control(I, enforce, #{ control := true, replay := served }, Request, Opts) ->
    case lib_gas_ledger:get(I, control_key(Request, Opts), undefined) of
        undefined -> ok;
        _ -> paid
    end;
claim_control(_, _, _, _, _) -> ok.

%% @doc Whether to charge a control now: a `served' control the first time it
%% is charged, a `once' control (claimed at admission) always.
charge_control(#{ i := I, quote := #{ control := true, replay := served }, request := Request,
        opts := Opts }, enforce) ->
    lib_gas_ledger:insert_new(I, {control_key(Request, Opts), now_ms()});
charge_control(_, _) -> true.

release_control(Request, Opts) when is_map(Request) ->
    case mode(Opts) == enforce andalso classify(Request, Opts) of
        #{ control := true, replay := once } ->
            lib_gas_ledger:delete(instance(Opts), control_key(Request, Opts));
        _ -> ok
    end;
release_control(_, _) -> ok.

control_key(Request, Opts) ->
    {<<"control">>, hb_message:id(only_signatures(Request), signed, Opts)}.

%% @doc Why an admission has no account: a signed control without exactly one
%% verified private-key signer on the message itself (`no_signer'), or any
%% other request without one whose signature covers its path (`unsigned').
no_payer(#{ control := true }) -> no_signer;
no_payer(_) -> unsigned.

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
        _ -> signature_payers(Request, Opts)
    end;
payers(_, _) -> [].

%% @doc The verified private-key signers of the message itself, whatever keys
%% their commitments cover: a signed control's payer (`?CONTROLS').
signature_payers(Request, Opts) when is_map(Request) ->
    case maps:get(<<"commitments">>, Request, undefined) of
        Comms when is_map(Comms), map_size(Comms) > 0 ->
            Signed = only_signatures(Request),
            [S || S <- hb_message:signers(Signed, Opts), verifies(Signed, S, Opts)];
        _ -> []
    end;
signature_payers(_, _) -> [].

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
pay(#{ prices := undefined }, _Price) -> {refused, no_prices};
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

spend_welcome(#{ i := I, l := L, prices := Prices }, Key = {_, welcome, Acc}, Price) ->
    case lib_gas_ledger:take(I, Key, 1, 0) of
        false -> {refused, welcome_used};
        true ->
            case pool_pay(I, L, Prices, Price) of
                {ok, T, Units} ->
                    % What the float has covered, repaid at the first deposit
                    % (`settle_welcomes/2').
                    lib_gas_ledger:add(I, {L, <<"wcost">>, Acc, T}, Units),
                    lib_gas_ledger:add(I, {L, <<"wwrites">>, Acc}, 1),
                    {ok, welcome, T, Units};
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
        % The class each `(process, Action)' is priced at, where it is not
        % the write's own (`action_priced/1').
        actions =>
            maps:from_list(
                [
                    {key(P), maps:from_list([{hb_util:bin(A), string:lowercase(hb_util:bin(Cl))}
                        || {A, Cl} <- maps:to_list(as_map(ByAction))])}
                ||
                    {P, ByAction} <- maps:to_list(as_map(field(<<"actions">>, Raw, #{})))
                ]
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
        % The least deposit share the desk credits: PUSD units, or per token
        % (its units).
        min_share =>
            case field(<<"min-share">>, Raw, 0) of
                MS when is_map(MS) -> maps:from_list([{key(T), nonneg(V)} || {T, V} <- maps:to_list(MS)]);
                MS -> nonneg(MS)
            end,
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
%% Every pass reads the node's live options (`node_opts/1'), whatever options
%% the instance was started with, and the desk first: nothing before it may
%% stop it being read.
on_tick(I, Opts0) ->
    Opts = node_opts(Opts0),
    case hb_opts:get(gas_desk, undefined, Opts) of
        undefined -> ok;
        Desk -> catch refresh_desk(I, hb_util:bin(Desk), Opts)
    end,
    catch ensure_metrics(I, Opts),
    Mode = mode(Opts),
    catch warn_exemptions(I, Opts),
    Mode =/= off andalso (catch apply_matches(I, ledger(Mode))),
    chain_mode(Opts) == shadow andalso (catch apply_matches(I, ?CHAIN_LEDGER)),
    Mode =/= off andalso (catch settle_welcomes(I, ledger(Mode))),
    chain_mode(Opts) == shadow andalso (catch settle_welcomes(I, ?CHAIN_LEDGER)),
    catch lib_gas_chain:sweep(I, Opts),
    Mode =/= off andalso warn_unread_desk(I, Opts),
    set_gauges(I, Mode),
    ok.

%% @doc `gas_exempt_processes', `gas_exempt_signers' and `gas_exempt_spawners'
%% are read and ignored: nobody is exempt, in any mode. Say so once.
warn_exemptions(I, Opts) ->
    Set =
        [
            K
        ||
            K <- [gas_exempt_processes, gas_exempt_signers, gas_exempt_spawners],
            hb_opts:get(K, [], Opts) =/= []
        ],
    Set =/= [] andalso
        lib_gas_ledger:cache_insert_new(I, exemptions_warned, true, infinity) andalso
        ?event(warning, {gas_exemptions_ignored, {options, Set}}),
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
    % What settlements credited each sending key's clearing account, in PUSD
    % units (`clearing_reserve/5'): gas-desk.lua publishes `clearing' as
    % `{"in": {<key>: {<token>: <cumulative>}}, "out": ...}'.
    Inbound = as_map(field(<<"in">>, as_map(published(<<"clearing">>, State, Opts)), #{})),
    Clearing =
        [
            {key(AccRaw), lists:sum([nonneg(N) * Den div Num
                || {T, N} <- maps:to_list(C), {Num, Den} <- [rate_of(Prices, key(T))]])}
        ||
            {AccRaw, Row} <- maps:to_list(Inbound),
            C <- [as_map(Row)],
            map_size(C) > 0
        ],
    % And each total as settled, per key and token: the next settlement is
    % exactly the one whose `X-Gas-Cumulative' less its quantity is this
    % (`settlement_carried/3').
    Settled =
        [
            {{clrin, key(AccRaw), key(T)}, nonneg(N)}
        ||
            {AccRaw, Row} <- maps:to_list(Inbound),
            {T, N} <- maps:to_list(as_map(Row))
        ],
    ClearingEntries =
        [{{clr, Acc}, N} || {Acc, N} <- Clearing] ++ Settled ++
            [{clearing_accounts, [Acc || {Acc, _} <- Clearing]}],
    lib_gas_ledger:desk_replace(
        I,
        PricesEntries ++ AccountEntries ++ GrantEntries ++ PoolEntries ++ ClearingEntries ++
            [
                {desk, Desk},
                {slot, Slot},
                {refreshed_at, now_ms()},
                {depositors, [key(A) || A <- maps:keys(Accounts)]}
            ]
    ),
    _ = Prices,
    ok.

rate_of(undefined, _T) -> {1, 1};
rate_of(Prices, T) -> rate(Prices, T).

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
            % Claimed first (one tick at a time), and given back if the pool
            % cannot pay yet: the match is made when it can be, once.
            case lib_gas_ledger:insert_new(I, {{L, matched_once, Acc}, 0}) of
                false -> ok;
                true ->
                    Amount = min(Deposit * Pct div 100, units(Prices, T, Cap)),
                    case lib_gas_ledger:add_upto(I, {L, pool, T}, Amount, pool_deposited(I, L, T)) of
                        false -> lib_gas_ledger:remove(I, {L, matched_once, Acc});
                        true ->
                            lib_gas_ledger:add(I, {L, poolhour, hour(), T}, Amount),
                            lib_gas_ledger:add(I, {L, matched, Acc, T}, Amount),
                            lib_gas_ledger:add(I, {L, matched_total, T}, Amount),
                            lib_gas_ledger:put(I, {L, matched_once, Acc}, Amount),
                            metric(I, inc, gas_charged_units_total,
                                [token_metric(#{ prices => Prices }, T), match], Amount)
                    end
            end
    end.

%% @doc The welcome grant is a sponsored float, not a gift (Tyler,
%% 2026-12-06). When a wallet's first deposit is credited, its unused welcome
%% writes are retired, and what its spent ones cost the sponsor pool is
%% repaid to the pool from that deposit: the wallet then has its deposit
%% less what the float covered, and the sponsor is whole. Once per wallet,
%% across ticks and restarts (`wsettled', durable). A wallet that had
%% deposited before the ledger first ran this (`wfloat') keeps what it has.
settle_welcomes(I, L) ->
    case prices_of(I) of
        undefined -> ok;
        Prices ->
            Depositors = lib_gas_ledger:desk_get(I, depositors, []),
            case lib_gas_ledger:get(I, {L, <<"wfloat">>}, undefined) of
                undefined ->
                    [lib_gas_ledger:insert_new(I, {{L, <<"wsettled">>, Acc}, 0})
                        || Acc <- Depositors, deposited_token(I, Prices, Acc) =/= false],
                    lib_gas_ledger:put(I, {L, <<"wfloat">>}, now_ms());
                _ ->
                    [
                        settle_welcome(I, L, Prices, Acc, T)
                    ||
                        Acc <- Depositors,
                        lib_gas_ledger:get(I, {L, <<"wsettled">>, Acc}, undefined) == undefined,
                        T <- [deposited_token(I, Prices, Acc)],
                        T =/= false
                    ]
            end,
            ok
    end.

settle_welcome(I, L, Prices, Acc, T) ->
    case lib_gas_ledger:insert_new(I, {{L, <<"wsettled">>, Acc}, 0}) of
        false -> ok;
        true ->
            Granted = lib_gas_ledger:get(I, {L, welcome_granted, Acc}, 0),
            case is_integer(Granted) andalso Granted > 0 of
                false -> ok;
                true ->
                    Unused = retire_welcome(I, {L, welcome, Acc}),
                    % Repaid in the token each write was paid in; writes
                    % spent before costs were recorded, at today's write price.
                    Recorded = [{Tk, lib_gas_ledger:get(I, {L, <<"wcost">>, Acc, Tk}, 0)} || Tk <- tokens(Prices)],
                    Unrecorded =
                        max(0, Granted - Unused - lib_gas_ledger:get(I, {L, <<"wwrites">>, Acc}, 0)),
                    Write = units(Prices, T, maps:get(<<"write">>, maps:get(classes, Prices), 0)),
                    Owed = [{Tk, U + case Tk of T -> Unrecorded * Write; _ -> 0 end} || {Tk, U} <- Recorded],
                    lists:foreach(
                        fun({Tk, U}) when U > 0 ->
                                lib_gas_ledger:add(I, {L, spent, Acc, Tk}, U),
                                lib_gas_ledger:add(I, {L, poolcredit, Tk}, U);
                           (_) -> ok
                        end,
                        Owed),
                    lib_gas_ledger:put(I, {L, <<"wsettled">>, Acc}, lists:sum([U || {_, U} <- Owed]))
            end
    end.

%% Take what is left of a welcome grant, atomically against a write that
%% spends one of its writes at the same time. Returns how many it took.
retire_welcome(I, Key) ->
    case lib_gas_ledger:get(I, Key, 0) of
        Left when is_integer(Left), Left > 0 ->
            case lib_gas_ledger:take(I, Key, Left, 0) of
                true -> Left;
                false -> retire_welcome(I, Key)
            end;
        _ -> 0
    end.

%% The first token of the pay order an account has a deposit in, or `false'.
deposited_token(I, Prices, Acc) ->
    case [T || T <- tokens(Prices), lib_gas_ledger:desk_get(I, {dep, Acc, T}, 0) > 0] of
        [T | _] -> T;
        [] -> false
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

%% @doc The node's ledger. It runs with the node's own options, whoever
%% starts it (`node_opts/1'): rc8.3 let a compute worker start it at boot
%% with the worker's options, and on every node the desk was never read,
%% prices stayed null and every paid write was refused 503 for hours
%% (2026-12-08).
instance(Opts) ->
    case lib_gas_ledger:running(Opts) of
        undefined -> lib_gas_ledger:instance(node_opts(Opts), fun on_tick/2, fun durable/1);
        I -> I
    end.

%% @doc Start the node's ledger at boot, with the node message the server is
%% about to hold (`hb_http_server:new_server/1', which names its server in
%% it), beside the listener rather than after it: the first write's gas, the
%% deliverers and `/prices' wait for the ledger alone, never for the server to
%% come up and a caller to start it (Paralith, 2026-12-10: 13 minutes before
%% a write was admitted). A node with no gas starts nothing.
boot(NodeOpts) ->
    case mode(NodeOpts) == off andalso chain_mode(NodeOpts) == off of
        true -> ok;
        false ->
            case lib_gas_ledger:running(NodeOpts) of
                undefined -> lib_gas_ledger:instance(NodeOpts, fun on_tick/2, fun durable/1);
                I -> I
            end,
            ok
    end.

%% @doc The node's ledger for a caller that is not the node's request path (a
%% compute worker, the deliverer: `lib_gas_chain'): the instance if it runs,
%% else one started with the node's live options, else `undefined' while the
%% node's options cannot be read yet (its server is not up). Never started on
%% the caller's own options.
node_instance(Opts) ->
    case lib_gas_ledger:running(Opts) of
        undefined ->
            case live_node_opts(Opts) of
                {ok, Node} -> lib_gas_ledger:instance(Node, fun on_tick/2, fun durable/1);
                error -> undefined
            end;
        I -> I
    end.

%% The node's live options (its HTTP server's node message), else `Opts'.
node_opts(Opts) ->
    case live_node_opts(Opts) of
        {ok, Node} -> Node;
        error -> Opts
    end.

%% The node message of this node's HTTP server: the one `Opts' name, else the
%% one its wallet runs (`hb_http_server' names a server by its wallet's
%% address), as the server holds it now.
live_node_opts(Opts) ->
    Server =
        case hb_opts:get(http_server, no_server_ref, Opts) of
            no_server_ref ->
                catch hb_util:human_id(ar_wallet:to_address(
                    hb_opts:get(priv_wallet, no_viable_wallet, Opts)));
            Ref -> Ref
        end,
    case catch hb_http_server:get_opts(#{ <<"http-server">> => Server }) of
        Node when is_map(Node), map_size(Node) > 1 -> {ok, Node#{ <<"http-server">> => Server }};
        _ -> error
    end.

%% @doc The rows written to the store: balances and what was spent from them
%% (spent, grant usage, pool spending, top-ups), matches, and welcome grants.
%% IP limits and hourly counts are in memory only: a restart resets them.
durable({_, Tag, _}) when Tag == nodehour; Tag == issued -> false;
durable({_, Tag, _, _}) when Tag == ipday; Tag == v6day; Tag == poolhour -> false;
durable({_, freeq, _, _, _}) -> false;
% The recent chains kept for `/chains': memory only. A chain in flight, its
% hold and its membership are durable rows with binary keys (`lib_gas_chain').
durable({_, crec, _}) -> false;
durable({_, crecent_n}) -> false;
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
    Counter(gas_chain_free_roots_total, [], "Chains begun by a free top-up."),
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

null_if(undefined) -> null;
null_if(V) -> V.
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
    % An account's `c' (`clearing/3') is published as gas-desk.lua does: under
    % `clearing.in', by the key it was settled for.
    Inbound = maps:fold(fun(A, Row, Acc) ->
            case maps:find(<<"c">>, Row) of {ok, C} -> Acc#{ A => C }; error -> Acc end
        end, #{}, Accounts),
    State = #{
        <<"prices">> => hb_json:encode(test_prices(token(Opts), Desk, PriceOverrides)),
        <<"accounts">> => hb_json:encode(maps:map(fun(_, Row) -> maps:remove(<<"c">>, Row) end,
            Accounts)),
        <<"pool">> => hb_json:encode(Pool),
        <<"clearing">> => hb_json:encode(#{ <<"in">> => Inbound, <<"out">> => #{} })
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

%% @doc A wallet the node has never seen is shown the welcome its first write
%% would be granted, `prospective': all of it with no `needs-key', and with
%% one only once a process publishes its key. Once it has a welcome row, or
%% has deposited, the view is what it has, and `prospective' is gone.
welcome_prospective_test() ->
    Opts = test_opts(#{}),
    Target = new_id(),
    set_desk(Opts, #{}, #{ token(Opts) => 100000 }),
    New = ar_wallet:new(),
    ?assertMatch(#{ <<"granted">> := 0, <<"left">> := 3, <<"prospective">> := true,
        <<"hour-left">> := H } when H > 0, maps:get(<<"welcome">>, account_json(Opts, New))),
    ?assertEqual({ok, true}, write(write_req(New, Target, #{}, <<"10.0.0.1">>), Opts)),
    ?assertEqual(#{ <<"granted">> => 3, <<"left">> => 2 },
        maps:get(<<"welcome">>, account_json(Opts, New))),
    Depositor = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(Depositor), 1000), #{ token(Opts) => 100000 }),
    ?assertEqual(#{ <<"granted">> => 0, <<"left">> => 0 },
        maps:get(<<"welcome">>, account_json(Opts, Depositor))),
    Keyed = test_opts(#{}),
    Game = new_id(),
    set_desk(Keyed, #{}, #{ token(Keyed) => 100000 },
        #{ <<"welcome">> =>
            #{ <<"writes">> => 3, <<"per-ip-day">> => 10, <<"per-v6-48-day">> => 10,
                <<"per-node-hour">> => 300,
                <<"needs-key">> =>
                    #{ <<"processes">> => [Game], <<"key">> => <<"player-{address}">>,
                        <<"actions">> => [<<"Join">>] } } }),
    ?assertMatch(#{ <<"left">> := 0, <<"prospective">> := true, <<"hour-left">> := 300 },
        maps:get(<<"welcome">>, account_json(Keyed, ar_wallet:new()))),
    Known = ar_wallet:new(),
    {ok, _} = lib_process_cache:write(Game, 1, #{ <<"player-", (address(Known))/binary>> => <<"{}">> }, Keyed),
    ?assertMatch(#{ <<"left">> := 3, <<"prospective">> := true },
        maps:get(<<"welcome">>, account_json(Keyed, Known))).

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
    % `gas_exempt_signers' is read and ignored: nobody is exempt.
    Exempt = test_opts(#{ <<"gas-exempt-signers">> => [address(Broke)] }),
    set_desk(Exempt, #{}, #{}),
    ?assertEqual({ok, 1}, Estimate(SignedRead, Exempt)),
    % At assignment: a write costs its class at its target's multiplier.
    {ok, true} = write(write_req(Broke, Heavy), Opts),
    ?assertEqual(75, spent(Opts, Broke)),
    {ok, true} = write(write_req(Broke, new_id()), Opts),
    ?assertEqual(75 + ?PRICE, spent(Opts, Broke)).

%% @doc A signed control is signed over its own keys, never the path it is
%% posted to: a peer's location record (`/~location@1.0/known'), a peer's root
%% endorsement request (`/~bridge-attestor@1.0/root-endorse'), an operator's
%% control (`/~gas-ledger@1.0/topup'). Under enforce it is priced as a write and
%% charged to that signer, never refused as unsigned and never free, and at
%% most once per signed message: a replay of an idempotent (`served') control
%% is answered and not charged; of any other (`once') it is refused (409)
%% before its handler runs, at its route or another, unless the first did not
%% succeed. Without exactly one verified signer it is refused (422,
%% `no_signer'). The same signed message at any other path has no payer.
signed_control_charged_to_signer_test() ->
    Opts = test_opts(#{ <<"gas-mode">> => <<"enforce">> }),
    Operator = maps:get(<<"priv-wallet">>, Opts),
    Peer = ar_wallet:new(),
    Other = ar_wallet:new(),
    set_desk(Opts,
        maps:merge(deposit(Opts, address(Peer), 10 * ?PRICE),
            deposit(Opts, address(Operator), 10 * ?PRICE)), #{}),
    Signed =
        fun(Fields, Wallets) ->
            lists:foldl(fun(W, M) -> hb_message:commit(M, #{ <<"priv-wallet">> => W }) end,
                Fields, Wallets)
        end,
    Record = #{ <<"type">> => <<"location">>, <<"url">> => <<"https://peer.example">>,
        <<"nonce">> => 1, <<"time-to-live">> => 1000 },
    Intent = #{ <<"action">> => <<"Move">>, <<"moveid">> => <<"7">> },
    TopUp = #{ <<"type">> => <<"gas-topup">>, <<"account">> => address(Other), <<"amount">> => 1 },
    % As p4 hands it on: posted at `Path', and no signer covered that path.
    At =
        fun(Msg, Path) ->
            hb_private:set(Msg#{ <<"path">> => Path, <<"method">> => <<"POST">> },
                <<"p4-payers">>, [], Opts)
        end,
    Estimate = fun(Req) -> estimate(#{}, #{ <<"request">> => Req }, Opts) end,
    Charge =
        fun(Req) ->
            charge(#{}, #{ <<"path">> => <<"charge">>, <<"quantity">> => ?PRICE,
                <<"request">> => Req, <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } }, Opts)
        end,
    Respond = fun(Req, Status) -> price(#{}, #{ <<"request">> => Req, <<"status">> => Status }, Opts) end,
    Run =
        fun(Req) ->
            ?assertEqual({ok, ?PRICE}, Estimate(Req)),
            ?assertMatch({ok, B} when B =:= true; B >= ?PRICE, admit(Req, Opts)),
            ?assertEqual({ok, ?PRICE}, Respond(Req, 200)),
            ?assertEqual({ok, true}, Charge(Req))
        end,
    Known = At(Signed(Record, [Peer]), <<"/~location@1.0/known">>),
    Endorse = At(Signed(Intent, [Peer]), <<"/~bridge-attestor@1.0/root-endorse">>),
    Control = At(Signed(TopUp, [Operator]), <<"/~gas-ledger@1.0/topup">>),
    [Run(Req) || Req <- [Known, Endorse, Control]],
    ?assertEqual(2 * ?PRICE, spent(Opts, Peer)),
    ?assertEqual(?PRICE, spent(Opts, Operator)),
    % Served again: answered, not charged.
    [Run(Req) || Req <- [Known, Endorse]],
    ?assertEqual(2 * ?PRICE, spent(Opts, Peer)),
    % A `once' control again, here or at another `once' route: 409, before its handler.
    ?assertMatch({error, #{ <<"status">> := 409 }}, admit(Control, Opts)),
    ?assertMatch({error, #{ <<"status">> := 409 }},
        admit(Control#{ <<"path">> => <<"/~location@1.0/node">> }, Opts)),
    ?assertEqual(?PRICE, spent(Opts, Operator)),
    % A `once' control that failed is not charged, and may be sent again.
    Failing = At(Signed(TopUp#{ <<"amount">> => 2 }, [Operator]), <<"/~gas-ledger@1.0/topup">>),
    ?assertEqual({ok, 9 * ?PRICE}, admit(Failing, Opts)),
    ?assertEqual({ok, 0}, Respond(Failing, 400)),
    ?assertEqual({ok, 9 * ?PRICE}, admit(Failing, Opts)),
    ?assertEqual(?PRICE, spent(Opts, Operator)),
    % No signer, or two: no payer, refused as such; nobody is charged.
    [
        begin
            {_, Quote} = price_request(instance(Opts), Req, Opts),
            ?assertEqual(no_signer, no_payer(Quote)),
            ?assertMatch({error, #{ <<"status">> := 422 }}, admit(Req, Opts)),
            ?assertMatch({error, #{ <<"status">> := 400 }}, Charge(Req))
        end
    ||
        Req <- [At(Record, <<"/~location@1.0/known">>),
            At(Signed(Record#{ <<"nonce">> => 3 }, [Peer, Other]), <<"/~location@1.0/known">>)]
    ],
    % The same record at any other path is a read its signer did not sign.
    Elsewhere = At(Signed(Record#{ <<"nonce">> => 4 }, [Peer]), <<"/x~process@1.0/compute">>),
    ?assertEqual({ok, 1}, Estimate(Elsewhere)),
    ?assertEqual({ok, 0}, admit(Elsewhere, Opts)),
    {_, ElsewhereQuote} = price_request(instance(Opts), Elsewhere, Opts),
    ?assertEqual(unsigned, no_payer(ElsewhereQuote)),
    % An unsigned GET of the node's own location stays a free read.
    ?assertEqual({ok, 0}, Estimate(#{ <<"path">> => <<"/~location@1.0/node">>, <<"method">> => <<"GET">> })),
    ?assertEqual(2 * ?PRICE, spent(Opts, Peer)),
    ?assertEqual(?PRICE, spent(Opts, Operator)),
    ?assertEqual(0, spent(Opts, Other)).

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
    ?assertEqual([], StoredTags -- [spent, welcome, welcome_granted, pool, issued_total,
        <<"wcost">>, <<"wwrites">>, <<"wfloat">>, <<"wsettled">>]),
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
    % The node's own messages are paid by the node's key like any other, from
    % HTTP or not; a local message is charged to its signer.
    Node = maps:get(<<"priv-wallet">>, Opts),
    ?assertMatch({error, #{ <<"status">> := 402 }}, Hook(<<"http">>, NodeMsg(), #{})),
    set_desk(Opts, maps:merge(deposit(Opts, address(Owner), 2 * ?PRICE),
        deposit(Opts, address(Node), 2 * ?PRICE)), #{}),
    ?assertMatch({ok, _}, Hook(<<"http">>, NodeMsg(), #{})),
    ?assertMatch({ok, _}, Hook(<<"local">>, NodeMsg(), #{})),
    ?assertEqual(2 * ?PRICE, spent(Opts, Owner)),
    ?assertEqual(2 * ?PRICE, spent(Opts, Node)),
    Signer = ar_wallet:new(),
    set_desk(Opts, maps:merge(deposit(Opts, address(Owner), 2 * ?PRICE),
        deposit(Opts, address(Signer), ?PRICE)), #{}),
    Local = hb_message:commit(#{ <<"target">> => Target, <<"n">> => new_id() },
        #{ <<"priv-wallet">> => Signer }),
    ?assertMatch({ok, _}, Hook(<<"local">>, Local, #{})),
    ?assertEqual(?PRICE, spent(Opts, Signer)),
    % `gas_exempt_processes' is read and ignored: its deliveries are paid.
    Exempt = Opts#{ <<"gas-exempt-processes">> => [ProcID] },
    ?assertMatch({error, _}, Hook(<<"delivery">>, NodeMsg(), From)),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        schedule(#{}, #{ <<"source">> => <<"delivery">>, <<"body">> => NodeMsg(),
            <<"process">> => Target, <<"from-process">> => ProcID,
            <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } }, Exempt)),
    % Only the kernel may call it, and in enforce a crash fails closed (503).
    ?assertMatch({error, #{ <<"status">> := 401 }},
        schedule(#{}, #{ <<"source">> => <<"delivery">>, <<"body">> => M1 }, Opts)),
    ?assertMatch({error, #{ <<"status">> := 503 }},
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
    set_desk(Opts, maps:merge(deposit(Opts, address(Player), 3 * ?PRICE),
        deposit(Opts, address(Host), 2000000)), #{}),
    % The operator spawns a process, and pays for it like anyone.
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
            <<"on">> => #{ <<"schedule">> => #{ <<"device">> => <<"gas-ledger@1.0">> } }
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
    set_desk(Opts, maps:merge(deposit(Opts, address(Payer), 10 * ?PRICE),
        deposit(Opts, address(Host), 2000000)), #{},
        #{ <<"processes">> => #{ GameID => 20000 } }),
    Schedule =
        fun(Req) ->
            hb_ao:resolve(Game,
                Req#{ <<"path">> => <<"schedule">>, <<"method">> => <<"POST">>,
                    <<"priv">> => #{ <<"http-request">> => #{}, <<"ip">> => <<"10.9.9.9">> } },
                Opts)
        end,
    % The spawn is the node's own, paid by its key like anyone's.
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
    % `gas_exempt_processes' is ignored: no definition is made payable by it.
    ?assertMatch({error, #{ <<"status">> := 402 }},
        Deliver(Twice, Opts#{ <<"gas-exempt-processes">> => [Twice] })),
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

%% @doc Nobody is exempt, in any mode: `gas_exempt_spawners',
%% `gas_exempt_processes' and `gas_exempt_signers' are read and ignored, so
%% no exemption survives a change of mode. A launchpad's registrations, its
%% listed processes and the node's own key all pay.
exemptions_are_ignored_test() ->
    Yap = new_id(),
    Throwaway = ar_wallet:new(),
    lists:foreach(
        fun(ChainMode) ->
            Opts0 = test_opts(#{ <<"gas-exempt-spawners">> => [Yap], <<"gas-chain-mode">> => ChainMode }),
            Dao = owned_process([Throwaway], Opts0),
            Opts = Opts0#{ <<"gas-exempt-processes">> => [Dao],
                <<"gas-exempt-signers">> => [address(maps:get(<<"priv-wallet">>, Opts0))] },
            Node = maps:get(<<"priv-wallet">>, Opts),
            set_desk(Opts, #{}, #{}),
            ok = hb_process_view:update(Yap, 1,
                #{ <<"daos-3">> => hb_json:encode([#{ <<"id">> => Dao }]) }, full, Opts),
            ok = lib_gas_ledger:tick(instance(Opts)),
            Msg = hb_message:commit(#{ <<"n">> => new_id() }, Opts),
            ?assertMatch({error, #{ <<"status">> := 402 }},
                hook(<<"delivery">>, Msg, new_id(), #{ <<"from-process">> => Dao }, Opts)),
            ?assertMatch({error, #{ <<"status">> := 402 }},
                hook(<<"local">>, hb_message:commit(#{ <<"target">> => Dao, <<"n">> => new_id() }, Opts),
                    Dao, #{}, Opts)),
            ?assertEqual(0, spent(Opts, Node))
        end,
        [<<"off">>, <<"enforce">>]
    ).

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
%% A process never measured holds two writes here (one by default estimate),
%% so the numbers below stay small; `chain_unknown_action_test' sets it.
chain_opts(Extra) ->
    test_opts(maps:merge(
        #{ <<"gas-chain-mode">> => <<"enforce">>, <<"gas-chain-default-writes">> => 1 }, Extra)).

%% A desk account whose clearing account settlements credited `Units'.
clearing(Opts, Address, Units) -> #{ Address => #{ <<"c">> => #{ token(Opts) => Units } } }.

%% What the pushes a key signed hold, or held, of its clearing account here.
clr_used(Opts, Wallet) ->
    lib_gas_ledger:get(instance(Opts), {real, <<"clrused">>, key(address(Wallet))}, 0).

credit(Opts, Wallet) ->
    lib_gas_ledger:get(instance(Opts), {real, credit, key(address(Wallet)), key(token(Opts))}, 0).

held(Opts, Wallet) -> held(Opts, Wallet, real).
held(Opts, Wallet, L) -> lib_gas_ledger:get(instance(Opts), {L, <<"held">>, key(address(Wallet))}, 0).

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
    % With no `Gas-Limit', the next write holds twice the estimate.
    {{ok, _}, _} = c_root(Opts, W, A, #{}),
    ?assertEqual(2 * 150 - ?PRICE, held(Opts, W)).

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

%% @doc A process that messages itself is paid by its chain's payer past the
%% hold, until the payer has nothing left, and with nobody backing it stops
%% there: exactly `balance / price' assignments, then a 402 the deliverer
%% finishes as terminal (never retried).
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
    % The write and nineteen hops: 1000 / 50, the last sixteen past the hold.
    ?assertEqual(20, Slots),
    ?assertMatch({error, #{ <<"status">> := 402, <<"gas">> := <<"exhausted">> }}, Refused),
    ?assertEqual(1000, spent(Opts, W)),
    % The deliverer finishes the refused entry: the chain is released, ended.
    lib_gas_chain:entry_done(X, Slots, Opts),
    ?assertEqual(0, held(Opts, W)),
    #{ <<"recent">> := [Last | _], <<"by-action">> := [Row] } = chains_json(Opts),
    ?assertMatch(#{ <<"ended">> := <<"exhausted">>, <<"drawn">> := 1000, <<"overrun">> := 800 }, Last),
    ?assertMatch(#{ <<"ended">> := 1, <<"overruns">> := 1 }, Row),
    ?assertMatch(#{ <<"chain">> := #{ <<"ended">> := [_] } }, account_json(Opts, W)).

%% @doc A payer that never deposited is never owed: past its hold it pays
%% with the welcome writes it has left, then the grants made to the sending
%% process pay, exactly until they are spent. A token's Credit-Notice to a
%% recipient that loops charges the recipient's backers, never the token's.
chain_backing_pays_past_the_hold_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    [Fan, TokenFan] = [ar_wallet:new(), ar_wallet:new()],
    Token = new_id(),
    X = new_id(),
    set_desk(Opts,
        #{
            address(Fan) =>
                #{ <<"d">> => #{ token(Opts) => 1000 }, <<"g">> => #{ X => [2 * ?PRICE, 0, null, 1] } },
            address(TokenFan) =>
                #{ <<"d">> => #{ token(Opts) => 1000 }, <<"g">> => #{ Token => [1000, 0, null, 1] } }
        },
        #{ token(Opts) => 10000 }),
    % W has only its three welcome writes. The transfer holds itself and the notice.
    {{ok, _}, Root} = c_root(Opts, W, Token, #{ <<"gas-limit">> => <<"100">> }),
    c_compute(Opts, Token, 1, Root, 1),
    {{ok, _}, Notice} = c_hop(Opts, Token, 1, <<"1">>, X, #{ <<"action">> => <<"Credit-Notice">> }, #{}),
    c_compute(Opts, X, 1, Notice, 1),
    % X loops: past the hold, W's last welcome write pays once...
    {{ok, _}, L1} = c_hop(Opts, X, 1, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 2, L1, 1),
    % ...then X's backer pays, twice, then X stops.
    {{ok, _}, L2} = c_hop(Opts, X, 2, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 3, L2, 1),
    {{ok, _}, L3} = c_hop(Opts, X, 3, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 4, L3, 1),
    ?assertMatch({{error, #{ <<"gas">> := <<"exhausted">> }}, _}, c_hop(Opts, X, 4, <<"1">>, X, #{}, #{})),
    ?assertEqual(2 * ?PRICE, spent(Opts, Fan)),
    ?assertEqual(0, spent(Opts, TokenFan)),
    % W never deposited: it is never below zero.
    ?assertEqual(0, spent(Opts, W)),
    ?assertMatch(#{ <<"welcome">> := #{ <<"granted">> := 3, <<"left">> := 0 } }, account_json(Opts, W)),
    {ok, #{ <<"body">> := XAccount }} = account(#{}, #{ <<"account">> => X }, Opts),
    ?assertMatch(#{ <<"chain">> := #{ <<"backed">> := 100 } }, hb_json:decode(XAccount)).

%% @doc A hop that leaves for another node takes the other node's estimate
%% for its target out of the hold, and is no longer in flight here. A node
%% that does not take our gas ends the hop, and a write whose chains reach it
%% is refused at the start. The node that receives a push bills the signer
%% of the push (the sending node's float), whatever its trust in that node.
%% The two nodes take PUSD on different lanes of one root, as the live nodes
%% do, and the far one is asked over HTTP whether it takes our gas and what a
%% chain of its process costs.
chain_cross_node_test_() ->
    {timeout, 120, fun chain_cross_node/0}.
chain_cross_node() ->
    Opts = chain_opts(),
    I = instance(Opts),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    A = new_id(),
    Far = new_id(),
    PUSD = new_id(),
    set_lane(Opts, PUSD),
    {FarNode, Loc} = peer_node(PUSD),
    ?assertNotEqual(token(Opts), token(FarNode)),
    lib_gas_chain:update_estimate(instance(FarNode), real, key(Far), <<"Go">>, new_id(), 200, []),
    ?assertEqual(payable, probed(Opts, Loc)),
    ?assertEqual(200, asked(Opts, {peer_est, Loc, key(Far), <<"Go">>},
        fun() -> lib_gas_chain:forward_units(I, Loc, key(Far), <<"Go">>, ?PRICE, Opts) end)),
    {{ok, _}, Root} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"300">> }),
    c_compute(Opts, A, 1, Root, 1),
    Leave =
        fun(Slot) ->
            c_hop(Opts, A, Slot, <<"1">>, Far, #{},
                #{ <<"remote">> => true, <<"location">> => <<Loc/binary, "/", Far/binary, "~process@1.0/schedule">> })
        end,
    ?assertMatch({{ok, _}, _}, Leave(1)),
    % The forward is drawn; the hop is in flight until it lands there.
    ?assertEqual(250, spent(Opts, W)),
    ?assertEqual(50, held(Opts, W)),
    lib_gas_chain:entry_finished(A, 1, <<"1">>, false, Opts),
    % Landed, and the chain is quiet: 50 + 200, 50 back.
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

%% @doc A peer takes our gas when its desk takes a token of our family: a lane
%% of the root our own lane is of, though no two nodes share a lane token
%% (rc7 ended every crossing between the live nodes for that). A peer on
%% another root, or whose desk takes no token, does not, and a hop to it ends
%% with a 402 that says so. A peer with no desk is free. A table that states
%% no roots (a build before them) is judged on its tokens alone. While our
%% own lane cannot be read here no peer is judged: it counts as payable.
chain_peer_family_test_() ->
    {timeout, 120, fun chain_peer_family/0}.
chain_peer_family() ->
    Opts = chain_opts(),
    I = instance(Opts),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    PUSD = new_id(),
    set_lane(Opts, PUSD),
    ?assertEqual(PUSD, lib_gas_chain:token_root(I, token(Opts), Opts)),
    % A sibling lane: payable, and its table states its root.
    {Sibling, SiblingLoc} = peer_node(PUSD),
    ?assertEqual(payable, probed(Opts, SiblingLoc)),
    {ok, Res} = hb_http:get(SiblingLoc, <<"/~gas-ledger@1.0/prices">>, #{}),
    #{ <<"prices">> := #{ <<"tokens">> := Served } } = hb_json:decode(hb_ao:get(<<"body">>, Res, #{})),
    ?assertMatch(#{ <<"root">> := PUSD }, maps:get(token(Sibling), Served)),
    % Another root, and a desk that takes no token: unpayable.
    {_, StrangerLoc} = peer_node(new_id()),
    ?assertEqual(unpayable, probed(Opts, StrangerLoc)),
    {_, EmptyLoc} = peer_node(PUSD, #{ <<"tokens">> => #{}, <<"pay-order">> => [] }),
    ?assertEqual(unpayable, probed(Opts, EmptyLoc)),
    % No desk: nothing to pay.
    NoDeskLoc = lib_gas_chain:peer_base(hb_http_server:start_node(chain_opts())),
    ?assertEqual(free, probed(Opts, NoDeskLoc)),
    % A table that states no roots: another token is not ours; our own
    % token, or our root, is.
    {_, OldLoc} = peer_node(none),
    ?assertEqual(unpayable, probed(Opts, OldLoc)),
    Ours = [key(token(Opts)), key(PUSD)],
    Plain = #{ <<"symbol">> => <<"PUSD">> },
    ?assertEqual({ok, payable}, lib_gas_chain:verdict(Ours, #{ token(Opts) => Plain })),
    ?assertEqual({ok, payable}, lib_gas_chain:verdict(Ours, #{ PUSD => Plain })),
    ?assertEqual({ok, unpayable}, lib_gas_chain:verdict(Ours, #{ new_id() => Plain })),
    ?assertEqual({ok, unpayable}, lib_gas_chain:verdict(Ours, #{})),
    ?assertEqual(error, lib_gas_chain:verdict(unknown, #{ token(Opts) => Plain })),
    % A hop to an unpayable peer ends, visibly.
    [A, Far] = [new_id(), new_id()],
    {{ok, _}, Root} = c_root(Opts, W, A, #{}),
    c_compute(Opts, A, 1, Root, 1),
    ?assertMatch({{error, #{ <<"status">> := 402, <<"gas">> := <<"unpayable">> }}, _},
        c_hop(Opts, A, 1, <<"1">>, Far, #{},
            #{ <<"remote">> => true,
                <<"location">> => <<StrangerLoc/binary, "/", Far/binary, "~process@1.0/schedule">> })),
    % Our own lane unread: no root, and no verdict yet.
    Unread = chain_opts(),
    set_desk(Unread, #{}, #{}),
    ?assertEqual(unknown, lib_gas_chain:token_root(instance(Unread), token(Unread), Unread)),
    ?assertEqual(payable, lib_gas_chain:peer_status(instance(Unread), StrangerLoc, Unread)).

%% @doc Our own lane read before its lane info has loaded (a restart) shows no
%% root. Every peer of another token is then judged unpayable, so that verdict,
%% and the root it rests on, are kept for seconds, not `?PEER_MS': after the
%% rc8 roll Paralith ended every cross-node chain `unpayable' for ten minutes.
chain_peer_boot_test_() ->
    {timeout, 120, fun chain_peer_boot/0}.
chain_peer_boot() ->
    Opts = chain_opts(),
    I = instance(Opts),
    set_desk(Opts, #{}, #{}),
    {ok, _} = lib_process_cache:write(token(Opts), 1, #{ <<"balances">> => #{} }, Opts),
    Token = token(Opts),
    ?assertEqual(Token, lib_gas_chain:token_root(I, Token, Opts)),
    {_, SiblingLoc} = peer_node(new_id()),
    ?assertEqual(unpayable, probed(Opts, SiblingLoc)),
    Left = fun(Key) ->
        [{_, _, Expires}] = ets:lookup(maps:get(cache, I), Key),
        Expires - erlang:system_time(millisecond)
    end,
    ?assert(Left({peer, SiblingLoc}) =< ?PEER_RETRY_MS),
    ?assert(Left({token_root, Token}) =< ?PEER_RETRY_MS).

%% @doc A push to another node from a slot of no chain here (the RNG beacon
%% answering a casino on the public node) is paid by its sender's backers,
%% like any orphan hop, and leaves: the peer is on a lane of our root, so it
%% is never `unpayable'. With no backer it ends `exhausted', a 402 that says
%% so. rc7 ended every such push `unpayable' before looking for a chain.
chain_orphan_cross_node_test_() ->
    {timeout, 120, fun chain_orphan_cross_node/0}.
chain_orphan_cross_node() ->
    Opts = chain_opts(),
    I = instance(Opts),
    [Beacon, Unbacked, Casino] = [new_id(), new_id(), new_id()],
    Backer = ar_wallet:new(),
    set_desk(Opts,
        #{ address(Backer) => #{ <<"d">> => #{ token(Opts) => 1000 }, <<"g">> => #{ Beacon => [1000, 0, null, 1] } } },
        #{}),
    PUSD = new_id(),
    set_lane(Opts, PUSD),
    {FarNode, Loc} = peer_node(PUSD),
    ?assertNotEqual(token(Opts), token(FarNode)),
    lib_gas_chain:update_estimate(instance(FarNode), real, key(Casino), <<"Go">>, new_id(), 200, []),
    ?assertEqual(payable, probed(Opts, Loc)),
    ?assertEqual(200, asked(Opts, {peer_est, Loc, key(Casino), <<"Go">>},
        fun() -> lib_gas_chain:forward_units(I, Loc, key(Casino), <<"Go">>, ?PRICE, Opts) end)),
    Answer =
        fun(Sender) ->
            c_hop(Opts, Sender, 1, <<"1">>, Casino, #{},
                #{ <<"remote">> => true,
                    <<"location">> => <<Loc/binary, "/", Casino/binary, "~process@1.0/schedule">> })
        end,
    ?assertMatch({{ok, _}, _}, Answer(Beacon)),
    ?assertEqual(200, spent(Opts, Backer)),
    ?assertMatch({{error, #{ <<"status">> := 402, <<"gas">> := <<"exhausted">> }}, _}, Answer(Unbacked)).

%% Publish `Opts''s token as a lane of `Root'.
set_lane(Opts, Root) ->
    {ok, _} = lib_process_cache:write(token(Opts), erlang:unique_integer([positive, monotonic]),
        #{ <<"laneinfo">> => hb_json:encode(#{ <<"root">> => Root, <<"threshold">> => 1 }) }, Opts),
    ok.

%% A peer node on HTTP whose desk takes PUSD on a token of its own: a lane of
%% `Root', or, for `none', a token no node can read (so its table states no
%% root, as a build before roots serves it). Returns its options and location.
peer_node(Root) -> peer_node(Root, #{}).
peer_node(Root, PriceOverrides) ->
    FarOpts = chain_opts(),
    Root == none orelse set_lane(FarOpts, Root),
    set_desk(FarOpts, #{}, #{}, PriceOverrides),
    {FarOpts, lib_gas_chain:peer_base(hb_http_server:start_node(FarOpts))}.

%% What this node finds a peer's status to be, asked as the hook asks it.
probed(Opts, Loc) ->
    asked(Opts, {peer, Loc}, fun() -> lib_gas_chain:peer_status(instance(Opts), Loc, Opts) end).

%% Ask a peer in the background, as the hook does, and wait for the answer.
asked(Opts, Key, Ask) ->
    Ask(),
    await_answer(instance(Opts), Key, 200).

await_answer(_I, Key, 0) -> {no_answer, Key};
await_answer(I, Key, N) ->
    case lib_gas_ledger:cache_get(I, Key) of
        {ok, V} -> V;
        not_found ->
            timer:sleep(50),
            await_answer(I, Key, N - 1)
    end.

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
    set_desk(Opts, maps:merge(deposit(Opts, address(Op), 1000), deposit(Opts, Node, 4 * ?PRICE)), #{}),
    [A, B] = [new_id(), new_id()],
    {{ok, _}, Root} = c_root(Opts, Op, A, #{ <<"gas-limit">> => <<"100">> }),
    c_compute(Opts, A, 1, Root, 1),
    {{ok, _}, Hop} = c_hop(Opts, A, 1, <<"1">>, B, #{}, #{}),
    c_compute(Opts, B, 1, Hop, 0),
    ?assertEqual(2 * ?PRICE, spent(Opts, Op)),
    #{ <<"recent">> := [Last | _] } = chains_json(Opts),
    ?assertMatch(#{ <<"drawn">> := 100, <<"backed">> := 0 }, Last),
    ?assertEqual(key(address(Op)), key(maps:get(<<"payer">>, Last))),
    % The node's own key: one hold (twice A's largest estimate, 2 * 100), then refused.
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
    % The model in force runs in shadow too: X has no owner to charge.
    Opts = chain_opts(#{ <<"gas-chain-mode">> => <<"shadow">>, <<"gas-mode">> => <<"shadow">> }),
    W = ar_wallet:new(),
    X = new_id(),
    set_desk(Opts, deposit(Opts, address(W), 100), #{}),
    % The model in force charges the write; the chain model would refuse it.
    ?assertMatch({{ok, _}, _}, c_root(Opts, W, X, #{ <<"gas-limit">> => <<"400">> })),
    ?assertEqual(?PRICE, spent(Opts, W, shadow)),
    ?assertEqual(0, held(Opts, W, ?CHAIN_LEDGER)),
    % Two writes held, one drawn by the write.
    {{ok, _}, Root} = c_root(Opts, W, X, #{}),
    ?assertEqual(?PRICE, held(Opts, W, ?CHAIN_LEDGER)),
    c_compute(Opts, X, 1, Root, 1),
    {{ok, _}, Hop} = c_hop(Opts, X, 1, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 2, Hop, 1),
    ?assertEqual(0, held(Opts, W, ?CHAIN_LEDGER)),
    % Past its hold, with nothing left and nobody backing X: would end, allowed.
    {{ok, _}, Hop2} = c_hop(Opts, X, 2, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 3, Hop2, 0),
    ?assertEqual(2 * ?PRICE, spent(Opts, W, shadow)),
    #{ <<"mode">> := <<"shadow">>, <<"recent">> := [Last | _] } = chains_json(Opts),
    ?assertMatch(#{ <<"ended">> := <<"exhausted">> }, Last).

%% @doc A restart loses track of nothing: a chain, its hold, what it drew and
%% which chain each message and computed slot is of are durable rows. A hop
%% assigned before a restart and computed after it, and the hop after that,
%% are its chain's: drawn from its hold, never orphans.
chain_restart_keeps_membership_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    [A, B, C] = [new_id(), new_id(), new_id()],
    {{ok, _}, Root} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"300">> }),
    c_compute(Opts, A, 1, Root, 1),
    {{ok, _}, Hop} = c_hop(Opts, A, 1, <<"1">>, B, #{}, #{}),
    ?assertEqual(200, held(Opts, W)),
    % A crash: nothing is kept but what was flushed.
    ok = lib_gas_ledger:flush(instance(Opts)),
    ok = lib_gas_ledger:stop(Opts),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    ?assertEqual(200, held(Opts, W)),
    ?assertMatch(#{ <<"in-flight">> := 1 }, chains_json(Opts)),
    c_compute(Opts, B, 1, Hop, 1),
    {{ok, _}, Hop2} = c_hop(Opts, B, 1, <<"1">>, C, #{}, #{}),
    ?assertEqual(150, held(Opts, W)),
    c_compute(Opts, C, 1, Hop2, 0),
    ?assertEqual(0, held(Opts, W)),
    ?assertEqual(3 * ?PRICE, spent(Opts, W)),
    #{ <<"recent">> := [Last | _], <<"in-flight">> := 0 } = chains_json(Opts),
    ?assertMatch(#{ <<"process">> := A, <<"drawn">> := 150, <<"backed">> := 0, <<"ended">> := null,
        <<"released">> := <<"quiet">> }, Last),
    ?assertEqual(key(address(W)), key(maps:get(<<"payer">>, Last))),
    % Released: its rows are gone, from memory and from the store.
    ok = lib_gas_ledger:flush(instance(Opts)),
    ok = lib_gas_ledger:stop(Opts),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    I = instance(Opts),
    ?assertEqual([], [K || {K, _} <- lib_gas_ledger:select(I, [{{{real, '_', '_'}, '_'}, [], ['$_']}]),
        lists:member(element(2, K), [<<"chain">>, <<"cleft">>, <<"cdrawn">>, <<"cfly">>, <<"cseen">>])]),
    ?assertEqual([], [K || {K, _} <- lib_gas_ledger:select(I, [{{{real, '_', '_', '_'}, '_'}, [], ['$_']}]),
        lists:member(element(2, K), [<<"cpend">>, <<"cslot">>, <<"cloaded">>])]),
    % Its estimate and rollup are kept.
    {ok, #{ <<"body">> := Est }} =
        estimate(#{}, #{ <<"process">> => A, <<"action">> => <<"Go">> }, Opts),
    ?assertMatch(#{ <<"estimate">> := 150, <<"hold">> := 300 }, hb_json:decode(Est)),
    ?assertMatch(#{ <<"by-action">> := [#{ <<"chains">> := 1 }] }, chains_json(Opts)).

%% @doc An `Action' never measured holds what the most costly chain of its
%% process cost, and on a process never measured `gas_chain_default_writes'
%% writes: twice that, never one write.
chain_unknown_action_test() ->
    Opts = chain_opts(#{ <<"gas-chain-default-writes">> => 20 }),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 10000), #{}),
    P = new_id(),
    {ok, #{ <<"body">> := Est0 }} = estimate(#{}, #{ <<"process">> => P, <<"action">> => <<"Go">> }, Opts),
    ?assertMatch(#{ <<"estimate">> := 1000, <<"hold">> := 2000 }, hb_json:decode(Est0)),
    {{ok, _}, Root} = c_root(Opts, W, P, #{}),
    ?assertEqual(2 * 20 * ?PRICE - ?PRICE, held(Opts, W)),
    % It costs one write: (P, Go) and P are measured.
    c_compute(Opts, P, 1, Root, 0),
    ?assertEqual(0, held(Opts, W)),
    % Another Action of P: P's largest estimate, twice.
    {{ok, _}, _} = c_root(Opts, W, P, #{ <<"action">> => <<"Other">> }),
    ?assertEqual(2 * ?PRICE - ?PRICE, held(Opts, W)),
    % A Gas-Limit asks for more, never less.
    {{ok, _}, _} = c_root(Opts, W, new_id(), #{ <<"gas-limit">> => <<"100">> }),
    ?assertEqual(?PRICE + 2 * 20 * ?PRICE - ?PRICE, held(Opts, W)).

%% @doc Past its hold a chain is paid by its payer from what none of the
%% payer's chains holds, never below zero; then by the grants made to the
%% sending process; then it ends.
chain_overrun_paid_by_starter_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    Fan = ar_wallet:new(),
    [X, Y] = [new_id(), new_id()],
    set_desk(Opts,
        maps:merge(deposit(Opts, address(W), 6 * ?PRICE),
            #{ address(Fan) =>
                #{ <<"d">> => #{ token(Opts) => 1000 }, <<"g">> => #{ X => [2 * ?PRICE, 0, null, 1] } } }),
        #{}),
    {{ok, _}, Root} = c_root(Opts, W, X, #{}),
    c_compute(Opts, X, 1, Root, 1),
    % A second chain of W's, in flight: its hold is never drawn by X's.
    {{ok, _}, _} = c_root(Opts, W, Y, #{}),
    ?assertEqual(2 * ?PRICE, held(Opts, W)),
    Hop =
        fun(Slot) ->
            case c_hop(Opts, X, Slot, <<"1">>, X, #{}, #{}) of
                {{ok, _}, H} -> c_compute(Opts, X, Slot + 1, H, 1), ok;
                {Refused, _} -> Refused
            end
        end,
    % One hop in the hold, two from what W has unheld, two by X's backer.
    [ok = Hop(S) || S <- [1, 2, 3, 4, 5]],
    ?assertMatch({error, #{ <<"gas">> := <<"exhausted">> }}, Hop(6)),
    ?assertEqual(5 * ?PRICE, spent(Opts, W)),
    ?assertEqual(?PRICE, held(Opts, W)),
    ?assertEqual(2 * ?PRICE, spent(Opts, Fan)),
    Tok = token(Opts),
    ?assertMatch(#{ <<"balances">> := #{ Tok := #{ <<"balance">> := ?PRICE } } }, account_json(Opts, W)),
    lib_gas_chain:entry_done(X, 6, Opts),
    #{ <<"recent">> := [Last | _] } = chains_json(Opts),
    ?assertMatch(#{ <<"drawn">> := 200, <<"overrun">> := 100, <<"backed">> := 100,
        <<"ended">> := <<"exhausted">> }, Last).

%% @doc What is left of a hold that a hop does not fit goes back to its
%% payer, so the hop past it is paid from all the payer has: no residue of a
%% chain's own hold is ever kept from it. A spawn's cost sets no default for
%% the writes to the process it made.
chain_hold_residue_is_given_back_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 150), #{}),
    X = new_id(),
    {{ok, _}, Root} = c_root(Opts, W, X, #{ <<"gas-limit">> => <<"120">> }),
    c_compute(Opts, X, 1, Root, 1),
    {{ok, _}, H1} = c_hop(Opts, X, 1, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 2, H1, 1),
    ?assertEqual(20, held(Opts, W)),
    {{ok, _}, _} = c_hop(Opts, X, 2, <<"1">>, X, #{}, #{}),
    ?assertEqual(150, spent(Opts, W)),
    ?assertEqual(0, held(Opts, W)),
    % A spawn chain is no measure of a write's cost.
    I = instance(Opts),
    lib_gas_chain:update_estimate(I, real, key(X), <<>>, key(address(W)), 1000000, [], false),
    ?assertEqual(undefined, lib_gas_ledger:get(I, {real, <<"estmax">>, key(X)}, undefined)).

%% @doc The welcome grant is a float, not a gift: a wallet that spent 30 of its
%% welcome writes and then deposits has its deposit less those 30 writes, the
%% sponsor pool has them back, and its unused writes are retired. Once: a
%% restart between the deposit and the tick that sees it, more ticks, and a
%% second deposit change nothing more.
welcome_is_a_float_test() ->
    Opts = test_opts(#{}),
    Welcome = #{ <<"welcome">> => #{ <<"writes">> => 100, <<"per-ip-day">> => 2,
        <<"per-v6-48-day">> => 10, <<"per-node-hour">> => 300, <<"needs-key">> => null } },
    Pool = #{ token(Opts) => 100000 },
    set_desk(Opts, #{}, Pool, Welcome),
    W = ar_wallet:new(),
    Target = new_id(),
    [?assertEqual({ok, true}, write(write_req(W, Target), Opts)) || _ <- lists:seq(1, 30)],
    Tok = token(Opts),
    PoolLeft = fun() -> pool_balance(instance(Opts), real, key(Tok)) end,
    ?assertEqual(100000 - 30 * ?PRICE, PoolLeft()),
    ?assertMatch(#{ <<"welcome">> := #{ <<"left">> := 70 } }, account_json(Opts, W)),
    Settled =
        fun(Deposit) ->
            #{ <<"welcome">> := #{ <<"left">> := Left },
                <<"balances">> := #{ Tok := #{ <<"balance">> := Balance } } } = account_json(Opts, W),
            ?assertEqual(0, Left),
            ?assertEqual(Deposit - 30 * ?PRICE, Balance),
            ?assertEqual(100000, PoolLeft())
        end,
    % The deposit lands while the node is down: the first tick after the
    % restart settles it.
    ok = lib_gas_ledger:flush(instance(Opts)),
    ok = lib_gas_ledger:stop(Opts),
    set_desk(Opts, deposit(Opts, address(W), 5000), Pool, Welcome),
    Settled(5000),
    ok = lib_gas_ledger:tick(instance(Opts)),
    Settled(5000),
    ok = lib_gas_ledger:flush(instance(Opts)),
    ok = lib_gas_ledger:stop(Opts),
    set_desk(Opts, deposit(Opts, address(W), 5000), Pool, Welcome),
    Settled(5000),
    % A second deposit is a deposit, nothing more.
    set_desk(Opts, deposit(Opts, address(W), 8000), Pool, Welcome),
    Settled(8000),
    % Its writes are its own now.
    ?assertEqual({ok, true}, write(write_req(W, Target), Opts)),
    ?assertMatch(#{ <<"welcome">> := #{ <<"left">> := 0 } }, account_json(Opts, W)),
    ?assertEqual(30 * ?PRICE + ?PRICE, spent(Opts, W)).

%% @doc A hop nobody can pay ends its chain, never silently: a 402, the chain
%% recorded as ended where it stopped, and a warning event.
chain_unpaid_hop_ends_loudly_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    % Welcome writes only (never deposited): the write and one hop.
    set_desk(Opts, #{}, #{ token(Opts) => 10000 }),
    [A, B] = [new_id(), new_id()],
    {{ok, _}, Root} = c_root(Opts, W, A, #{}),
    c_compute(Opts, A, 1, Root, 1),
    {{ok, _}, Hop} = c_hop(Opts, A, 1, <<"1">>, B, #{}, #{}),
    c_compute(Opts, B, 1, Hop, 1),
    {{ok, _}, Hop2} = c_hop(Opts, B, 1, <<"1">>, A, #{}, #{}),
    c_compute(Opts, A, 2, Hop2, 1),
    Warnings = fun() -> maps:get(<<"gas_chain_ended">>, maps:get(<<"warning">>, hb_event:counters(), #{}), 0) end,
    Before = Warnings(),
    ?assertMatch({{error, #{ <<"status">> := 402, <<"gas">> := <<"exhausted">> }}, _},
        c_hop(Opts, A, 2, <<"1">>, B, #{}, #{})),
    ?assertEqual(Before + 1, Warnings()),
    lib_gas_chain:entry_done(A, 2, Opts),
    #{ <<"recent">> := [Last | _] } = chains_json(Opts),
    ?assertMatch(#{ <<"ended">> := <<"exhausted">>, <<"would-end-at">> := B }, Last),
    ?assertEqual(0, spent(Opts, W)).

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

%% @doc A free top-up is one the desk will credit: below its `min-share' it
%% is a paid write. A free chain is free within a hold like any other chain's:
%% a Credit-Notice loop it starts ends there.
chain_free_top_up_is_bounded_test() ->
    Opts = chain_opts(),
    Token = token(Opts),
    Desk = desk_id(Opts),
    set_desk(Opts, #{}, #{},
        #{ <<"min-share">> => 500,
            <<"free">> => [#{ <<"process">> => Token, <<"action">> => <<"Transfer">>,
                <<"recipient">> => Desk, <<"min-quantity">> => 100 }] }),
    Rich = ar_wallet:new(),
    publish_balance(Opts, Token, Rich, 10000),
    TopUp = fun(Q) -> #{ <<"action">> => <<"Transfer">>, <<"recipient">> => Desk, <<"quantity">> => Q } end,
    % Above the rule's minimum, below the desk's min-share: not free, and Rich has no gas.
    ?assertMatch({{error, #{ <<"status">> := 402 }}, _}, c_root(Opts, Rich, Token, TopUp(<<"400">>))),
    {{ok, _}, Root} = c_root(Opts, Rich, Token, TopUp(<<"600">>)),
    c_compute(Opts, Token, 1, Root, 1),
    % Its hold is two writes: the root and one notice. A loop past it ends.
    {{ok, _}, Notice} = c_hop(Opts, Token, 1, <<"1">>, Desk, #{ <<"action">> => <<"Credit-Notice">> }, #{}),
    c_compute(Opts, Desk, 1, Notice, 1),
    ?assertMatch({{error, #{ <<"gas">> := <<"exhausted">> }}, _},
        c_hop(Opts, Desk, 1, <<"1">>, Token, #{ <<"action">> => <<"Transfer">> }, #{})),
    ?assertEqual(0, spent(Opts, Rich)).

%% @doc One payer's costly chains move no one else's hold: the estimate is a
%% high percentile of one sample per payer per window, not the most any chain
%% cost.
chain_estimate_resists_griefing_test() ->
    Opts = chain_opts(),
    I = instance(Opts),
    [P, A] = [key(new_id()), <<"Go">>],
    [lib_gas_chain:update_estimate(I, real, P, A, key(new_id()), 100, []) || _ <- lists:seq(1, 10)],
    Attacker = key(new_id()),
    [lib_gas_chain:update_estimate(I, real, P, A, Attacker, 100000, []) || _ <- lists:seq(1, 20)],
    ?assertEqual(100, lib_gas_chain:estimate(I, real, P, A)),
    % One sample per payer: its twenty chains are one.
    ?assertEqual(11, map_size(lib_gas_ledger:get(I, {real, <<"estp">>, P, A}, #{}))),
    % A process nobody else uses is the attacker's own to raise.
    Q = key(new_id()),
    lib_gas_chain:update_estimate(I, real, Q, A, Attacker, 100000, []),
    ?assertEqual(100000, lib_gas_chain:estimate(I, real, Q, A)).

%% @doc An estimate nobody has used for longer than its samples last is
%% forgotten, rows and all: an Action an attacker names once is not a row
%% for ever.
chain_estimates_are_pruned_test() ->
    Opts = chain_opts(),
    I = instance(Opts),
    [P, A] = [key(new_id()), <<"Once">>],
    Old = erlang:system_time(millisecond) - 8 * 86400000,
    lib_gas_ledger:put(I, {real, <<"estp">>, P, A}, #{ key(new_id()) => [5000, Old] }),
    lib_gas_ledger:put(I, {real, <<"acc">>, P, A, <<"chains">>}, 1),
    lib_gas_ledger:put(I, {real, <<"estmax">>, P}, {5000, Old - 30 * 86400000}),
    Kept = key(new_id()),
    lib_gas_chain:update_estimate(I, real, Kept, A, key(new_id()), 500, []),
    [lib_gas_ledger:cache_delete(I, K) || K <- [chain_sweep, chain_prune]],
    lib_gas_chain:sweep(I, Opts),
    ?assertEqual(undefined, lib_gas_ledger:get(I, {real, <<"estp">>, P, A}, undefined)),
    ?assertEqual(undefined, lib_gas_ledger:get(I, {real, <<"acc">>, P, A, <<"chains">>}, undefined)),
    ?assertEqual(undefined, lib_gas_ledger:get(I, {real, <<"estmax">>, P}, undefined)),
    ?assertEqual(500, lib_gas_chain:estimate(I, real, Kept, A)).

%% @doc A message that waited past its chain's release (idle) is still its
%% payer's: it is drawn from what the payer has, never an orphan. A slot's
%% membership goes when its last entry is assigned.
chain_released_while_waiting_test() ->
    Opts = chain_opts(),
    I = instance(Opts),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    [A, B] = [new_id(), new_id()],
    {{ok, _}, Root} = c_root(Opts, W, A, #{}),
    c_compute(Opts, A, 1, Root, 1),
    [CId] = lib_gas_ledger:select(I, [{{{real, <<"chain">>, '$1'}, '_'}, [], ['$1']}]),
    lib_gas_chain:release(I, real, CId, idle),
    ?assertEqual(0, held(Opts, W)),
    {{ok, _}, _} = c_hop(Opts, A, 1, <<"1">>, B, #{}, #{}),
    ?assertEqual(2 * ?PRICE, spent(Opts, W)),
    ?assertEqual([], lib_gas_ledger:select(I, [{{{real, <<"cslot">>, key(A), 1}, '_'}, [], ['$_']}])),
    ?assertEqual([], lib_gas_ledger:select(I, [{{{real, <<"cloaded">>, key(A), 1}, '_'}, [], ['$_']}])).

%% @doc A chain idle past ten minutes with a message of it still in flight is
%% parked, not released: a push carrying another node's forwarded units that
%% is computed late still sends on, drawn exactly from what was left of what
%% was forwarded, and no further; the chain is released when nothing of it is
%% in flight. (2026-12-07: such pushes found their chain released and their
%% hops ended `exhausted', payer null, and the PUSD L1<->L2 peer window
%% froze.) A parked chain nothing touches for a day is released.
chain_idle_in_flight_is_parked_test() ->
    Opts = chain_opts(),
    I = instance(Opts),
    Peer = ar_wallet:new(),
    set_desk(Opts, maps:merge(deposit(Opts, address(Peer), 1000), clearing(Opts, address(Peer), 1000)), #{}),
    [X, Y, Z] = [new_id(), new_id(), new_id()],
    Push = #{ <<"from-process">> => new_id(), <<"from-slot">> => <<"1">>,
        <<"from-outbox-key">> => <<"1">>, <<"gas-forward">> => integer_to_binary(3 * ?PRICE) },
    {{ok, _}, Assignment} = c_root(Opts, Peer, X, Push),
    % Held from the sending key's clearing account, never its balance here.
    ?assertEqual(3 * ?PRICE, clr_used(Opts, Peer)),
    ?assertEqual(0, held(Opts, Peer)),
    [CId] = lib_gas_ledger:select(I, [{{{real, <<"chain">>, '$1'}, '_'}, [], ['$1']}]),
    Sweep = fun() ->
        lib_gas_ledger:cache_delete(I, chain_sweep),
        lib_gas_chain:sweep(I, Opts)
    end,
    Ago = fun(Ms) -> erlang:system_time(millisecond) - Ms end,
    % Assigned and not computed for more than ten minutes.
    lib_gas_ledger:put(I, {real, <<"cseen">>, CId}, Ago(600001)),
    Sweep(),
    ?assertMatch(#{ <<"reserved">> := false },
        lib_gas_ledger:get(I, {real, <<"chain">>, CId}, undefined)),
    ?assertEqual(0, held(Opts, Peer)),
    % Computed late, it sends on, as its chain's.
    c_compute(Opts, X, 1, Assignment, 1),
    {{ok, _}, HopY} = c_hop(Opts, X, 1, <<"1">>, Y, #{}, #{}),
    c_compute(Opts, Y, 1, HopY, 1),
    {{ok, _}, HopZ} = c_hop(Opts, Y, 1, <<"1">>, Z, #{}, #{}),
    ?assertEqual(0, spent(Opts, Peer)),
    % What was forwarded is spent: past it only the sender's backers pay
    % (Z has none), parked or not.
    c_compute(Opts, Z, 1, HopZ, 1),
    ?assertMatch({{error, #{ <<"gas">> := <<"exhausted">> }}, _}, c_hop(Opts, Z, 1, <<"1">>, X, #{}, #{})),
    ?assertEqual(0, spent(Opts, Peer)),
    ?assertEqual(3 * ?PRICE, clr_used(Opts, Peer)),
    lib_gas_chain:entry_done(Z, 1, Opts),
    #{ <<"recent">> := [Last | _] } = chains_json(Opts),
    ?assertMatch(#{ <<"chain">> := CId, <<"drawn">> := 150, <<"released">> := <<"quiet">> }, Last),
    ?assertEqual(0, held(Opts, Peer)),
    % Parked and never touched again for a day: released.
    {{ok, _}, _} = c_root(Opts, Peer, X, Push#{ <<"from-slot">> => <<"2">> }),
    [Lost] = lib_gas_ledger:select(I, [{{{real, <<"chain">>, '$1'}, '_'}, [], ['$1']}]),
    lib_gas_ledger:put(I, {real, <<"cseen">>, Lost}, Ago(600001)),
    Sweep(),
    ?assertNotEqual(undefined, lib_gas_ledger:get(I, {real, <<"chain">>, Lost}, undefined)),
    lib_gas_ledger:put(I, {real, <<"cpark">>, Lost}, Ago(86400001)),
    Sweep(),
    ?assertEqual([], lib_gas_ledger:select(I, [{{{real, '_', Lost}, '_'}, [], ['$_']}])),
    ?assertEqual(0, held(Opts, Peer)).

%% @doc A push holds what its sender's signature forwarded, and only that: a
%% `gas-forward' no signature commits (set after signing, by anyone on the
%% way) holds nothing; one a signature commits is what that signer pays (a
%% changed value fails the signature before any hook runs).
forwarded_only_as_signed_test() ->
    Opts = chain_opts(),
    Sender = ar_wallet:new(),
    Signed = hb_message:commit(#{ <<"target">> => new_id(), <<"gas-forward">> => <<"150">> },
        #{ <<"priv-wallet">> => Sender }, <<"ans104@1.0">>),
    ?assertEqual(150, forwarded(Signed, Opts)),
    Unstamped = hb_message:commit(#{ <<"target">> => new_id() },
        #{ <<"priv-wallet">> => Sender }, <<"ans104@1.0">>),
    ?assertEqual(undefined, forwarded(Unstamped#{ <<"gas-forward">> => <<"99999">> }, Opts)).

%% @doc A slot computed before anything started the ledger (the worker
%% catching up at boot) keeps its chain: computing starts the ledger, and the
%% slot's message is drawn from its chain, never ended as an orphan. (Public,
%% 2026-12-07 23:30: 200 Loan Wolf payouts at startup ended `exhausted',
%% payer null.)
chain_survives_compute_before_ledger_start_test() ->
    with_node(chain_opts(), fun(Opts) ->
        W = ar_wallet:new(),
        set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
        [A, B] = [new_id(), new_id()],
        {{ok, _}, Root} = c_root(Opts, W, A, #{}),
        ok = lib_gas_ledger:flush(instance(Opts)),
        ok = lib_gas_ledger:stop(Opts),
        ?assertEqual(undefined, lib_gas_ledger:running(Opts)),
        c_compute(Opts, A, 1, Root, 1),
        set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
        ?assertMatch({{ok, _}, _}, c_hop(Opts, A, 1, <<"1">>, B, #{}, #{})),
        ?assertEqual(2 * ?PRICE, spent(Opts, W))
    end).

%% @doc The ledger runs with the node's options, whoever starts it: started
%% at boot by a compute worker, whose options are not the node's (no desk
%% named here), it still reads the node's desk, and a paid write is taken.
%% (rc8.3, 2026-12-08: started that way on every node, the desk was never
%% read, prices stayed null and every paid write was refused 503 for hours.)
ledger_started_by_a_worker_reads_the_desk_test() ->
    with_node(chain_opts(), fun(Opts) ->
        W = ar_wallet:new(),
        publish_desk(Opts, deposit(Opts, address(W), 1000)),
        ?assertEqual(undefined, lib_gas_ledger:running(Opts)),
        Worker = maps:with([<<"priv-wallet">>, <<"store">>, <<"gas-node-name">>,
            <<"gas-chain-mode">>], Opts),
        ok = lib_gas_chain:computed(new_id(), 1, #{ <<"body">> => #{ <<"n">> => <<"1">> } },
            false, Worker),
        I = lib_gas_ledger:running(Opts),
        ?assertMatch(#{ owner := _ }, I),
        ok = lib_gas_ledger:tick(I),
        ?assertNotEqual(undefined, prices_of(I)),
        ?assertMatch({ok, _}, write(write_req(W, new_id()), Opts))
    end).

%% @doc A bridge replica computes PUSD in its own stores at boot: its compute
%% never starts the node's ledger on them. rc8.3 did, on all three nodes: the
%% ledger loaded none of its rows, never found the desk, and every paid write
%% was refused 503 (2026-12-08). The node's own request starts it, on the
%% node's options: the desk is read and a paid write is taken.
replica_compute_leaves_the_ledger_alone_test() ->
    with_node(chain_opts(), fun(Opts) ->
        W = ar_wallet:new(),
        set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
        {ok, true} = write(write_req(W, new_id()), Opts),
        ok = lib_gas_ledger:flush(instance(Opts)),
        ok = lib_gas_ledger:stop(Opts),
        % As `lib_bridge_replica:execution_opts/3' makes them from the
        % attestor's options at the start hook: the node's options with no
        % wallet and no server yet, on the replica's own stores, delivering
        % nothing.
        Own = [hb_test_utils:test_store(hb_store_lmdb)],
        Replica = (maps:without([<<"priv-wallet">>, <<"http-server">>], Opts))#{
            <<"store">> => Own, <<"process-store">> => Own,
            <<"scheduler-store">> => Own, <<"process-delivery">> => false },
        ok = lib_gas_chain:computed(new_id(), 1, #{ <<"body">> => #{ <<"n">> => <<"1">> } },
            true, Replica),
        % The node's ledger, with every row it had: the second write is
        % charged on top of the first.
        ?assertMatch({ok, true}, write(write_req(W, new_id()), Opts)),
        ?assertEqual(2 * ?PRICE, spent(Opts, W))
    end).

%% @doc A chain computed before the node can start its ledger (its server not
%% up yet) waits for it, then keeps its membership: here a minute, and its
%% next message is drawn from the chain, never ended.
chain_waits_for_a_late_ledger_test_() ->
    {timeout, 180, fun() ->
        with_node(chain_opts(), fun(Opts) ->
            W = ar_wallet:new(),
            set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
            [A, B] = [new_id(), new_id()],
            {{ok, _}, Root} = c_root(Opts, W, A, #{}),
            ok = lib_gas_ledger:flush(instance(Opts)),
            ok = lib_gas_ledger:stop(Opts),
            Server = maps:get(<<"http-server">>, Opts),
            persistent_term:erase({hb_http_server, node_msg, Server}),
            spawn(fun() ->
                timer:sleep(60000),
                persistent_term:put({hb_http_server, node_msg, Server}, Opts)
            end),
            T0 = erlang:monotonic_time(millisecond),
            c_compute(Opts, A, 1, Root, 1),
            ?assert(erlang:monotonic_time(millisecond) - T0 >= 55000),
            ?assertMatch({{ok, _}, _}, c_hop(Opts, A, 1, <<"1">>, B, #{}, #{})),
            ?assertEqual(2 * ?PRICE, spent(Opts, W))
        end)
    end}.

%% Publish a desk state the ledger has not read yet.
publish_desk(Opts, Accounts) ->
    Desk = desk_id(Opts),
    {ok, _} = lib_process_cache:write(Desk, erlang:unique_integer([positive, monotonic]), #{
        <<"prices">> => hb_json:encode(test_prices(token(Opts), Desk, #{})),
        <<"accounts">> => hb_json:encode(Accounts),
        <<"pool">> => hb_json:encode(#{}) }, Opts),
    ok.

%% Run `Fun' as a node whose HTTP server holds `Opts0' as its node message,
%% named by its wallet as `hb_http_server' names it.
with_node(Opts0, Fun) ->
    Server = hb_util:human_id(ar_wallet:to_address(
        hb_opts:get(priv_wallet, no_viable_wallet, Opts0))),
    Opts = Opts0#{ <<"http-server">> => Server },
    persistent_term:put({hb_http_server, node_msg, Server}, Opts),
    try Fun(Opts)
    after
        persistent_term:erase({hb_http_server, node_msg, Server}),
        catch lib_gas_ledger:stop(Opts)
    end.

%% @doc Releasing a chain reads that chain's rows, not every chain's: fifty
%% releases with 300,000 other rows in flight cost what they cost with none,
%% and each still takes its forwards with it. (Paralith, 2026-12-07: each
%% release read all ~2M rows, ~300 ms on the computing path of every slot
%% that ended a chain, and PUSD L1 fell 49,800 slots behind its schedule.)
chain_release_reads_only_its_rows_test() ->
    Opts = chain_opts(),
    I = instance(Opts),
    ets:insert(maps:get(rows, I),
        [{{real, <<"cslot">>, <<"filler">>, N}, #{}} || N <- lists:seq(1, 300000)]),
    Acc = <<"payer">>,
    CIds = lists:seq(1, 50),
    lists:foreach(
        fun(CId) ->
            lib_gas_ledger:put(I, {real, <<"chain">>, CId},
                #{ <<"process">> => <<"p">>, <<"display">> => <<"p">>, <<"action">> => <<"Go">>,
                    <<"estimate">> => 0, <<"limit">> => 0, <<"ended">> => null,
                    <<"payer">> => Acc, <<"account">> => Acc, <<"reserved">> => false,
                    <<"orphan">> => true }),
            lib_gas_ledger:put(I, {real, <<"cfly">>, CId}, 1),
            lib_gas_ledger:put(I, {real, <<"cfwd">>, CId, <<"https://peer">>}, CId)
        end,
        CIds),
    {Us, _} = timer:tc(fun() -> [lib_gas_chain:release(I, real, CId, quiet) || CId <- CIds] end),
    ?assertEqual([], lib_gas_ledger:select(I, [{{{real, <<"cfwd">>, '_', '_'}, '_'}, [], ['$_']}])),
    ?assertEqual([], lib_gas_ledger:select(I, [{{{real, <<"chain">>, '_'}, '_'}, [], ['$_']}])),
    ?assertMatch([#{ <<"chain">> := 50, <<"forwarded">> := #{ <<"https://peer">> := 50 } } | _],
        lib_gas_chain:recent(I, real)),
    ?assertMatch(N when N < 1000000, Us).

%% @doc A push from another node holds one estimate and nothing a process
%% wrote: a `Gas-Limit' on it is ignored. One that cannot be paid is refused
%% with a terminal `gas', so the pushing node's deliverer stops.
chain_push_holds_one_estimate_test() ->
    Opts = chain_opts(),
    Peer = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(Peer), 1000), #{}),
    Push = #{ <<"from-process">> => new_id(), <<"from-slot">> => <<"1">>,
        <<"from-outbox-key">> => <<"1">>, <<"gas-limit">> => <<"900">> },
    {{ok, _}, _} = c_root(Opts, Peer, new_id(), Push),
    % One estimate (one write by default here): the push's own price, nothing more held.
    ?assertEqual(0, held(Opts, Peer)),
    Broke = ar_wallet:new(),
    ?assertMatch({{error, #{ <<"status">> := 402, <<"gas">> := <<"exhausted">> }}, _},
        c_root(Opts, Broke, new_id(), Push)).

%% @doc In enforce the ledger fails closed: no price table is a 503 to retry,
%% never a free write. In shadow it allows.
gas_fails_closed_without_prices_test() ->
    Opts = chain_opts(),
    W = ar_wallet:new(),
    ?assertMatch({{error, #{ <<"status">> := 503 }}, _}, c_root(Opts, W, new_id(), #{})),
    Legacy = test_opts(#{}),
    ?assertMatch({error, #{ <<"status">> := 503 }}, write(write_req(W, new_id()), Legacy)),
    Shadow = test_opts(#{ <<"gas-mode">> => <<"shadow">> }),
    ?assertMatch({ok, _}, write(write_req(W, new_id()), Shadow)).

%% @doc A stored row this build cannot read back is set aside: the ledger
%% starts, with every other row.
unreadable_row_is_set_aside_test() ->
    Opts = test_opts(#{}),
    A = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(A), 10 * ?PRICE), #{}),
    {ok, true} = write(write_req(A, new_id()), Opts),
    ok = lib_gas_ledger:flush(instance(Opts)),
    ok = lib_gas_ledger:stop(Opts),
    Prefix = <<"gas-ledger/", (hb_util:encode(lib_gas_ledger_name(Opts)))/binary, "/r">>,
    Store = hb_opts:get(store, no_store, Opts),
    ok = hb_store:write(Store, #{ <<Prefix/binary, "/broken">> => <<131, 255, 0>> }, Opts),
    set_desk(Opts, deposit(Opts, address(A), 10 * ?PRICE), #{}),
    ?assertEqual(?PRICE, spent(Opts, A)).

%% @doc A first deposit's match is made once the pool can pay it, not lost
%% because it could not at first.
match_waits_for_the_pool_test() ->
    Opts = test_opts(#{}),
    A = ar_wallet:new(),
    Tok = token(Opts),
    Match = #{ <<"match">> => #{ <<"percent">> => 100, <<"cap">> => 1000 } },
    set_desk(Opts, deposit(Opts, address(A), 400), #{}, Match),
    ?assertMatch(#{ <<"balances">> := #{ Tok := #{ <<"matched">> := 0 } } }, account_json(Opts, A)),
    set_desk(Opts, deposit(Opts, address(A), 400), #{ Tok => 10000 }, Match),
    set_desk(Opts, deposit(Opts, address(A), 400), #{ Tok => 10000 }, Match),
    ?assertMatch(#{ <<"balances">> := #{ Tok := #{ <<"matched">> := 400 } } }, account_json(Opts, A)).

%% @doc The deliverer stamps a push for another node with the units its chain
%% forwards there (the peer's estimate for its target), and drops whatever a
%% process wrote under that name; a push to a process here carries none.
%% @doc The path a forwarding node asks its peer's estimate at is a binary
%% (every ask used to crash building it, so no estimate was ever learned).
peer_estimate_path_test() ->
    ?assertEqual(<<"/~gas-ledger@1.0/estimate?process=abc_-1&action=Hop">>,
        lib_gas_chain:estimate_path(<<"abc_-1">>, <<"Hop">>)),
    ?assert(is_binary(lib_gas_chain:estimate_path(<<"p">>, <<"A b">>))).

chain_stamp_test() ->
    Opts = chain_opts(),
    I = instance(Opts),
    set_desk(Opts, #{}, #{}),
    Far = new_id(),
    Loc = <<"https://peer.test:8443">>,
    lib_gas_ledger:cache_put(I, {peer, Loc}, payable, ?PEER_MS),
    lib_gas_ledger:cache_put(I, {peer_est, Loc, key(Far), <<"Go">>}, 200, ?PEER_MS),
    Written = #{ <<"action">> => <<"Go">>, <<"Gas_Forward">> => <<"999999">>, <<"target">> => Far },
    Stamped = lib_gas_chain:stamp(Written, Far, <<Loc/binary, "/", Far/binary, "~process@1.0/schedule">>, Opts),
    ?assertEqual(#{ <<"action">> => <<"Go">>, <<"target">> => Far, <<"gas-forward">> => <<"200">> }, Stamped),
    ?assertEqual(#{ <<"action">> => <<"Go">>, <<"target">> => Far },
        lib_gas_chain:stamp(Written, Far, undefined, Opts)),
    % Not cached yet: one write, and the estimate is asked for.
    Other = new_id(),
    ?assertMatch(#{ <<"gas-forward">> := <<"50">> },
        lib_gas_chain:stamp(#{ <<"action">> => <<"Go">> }, Other, Loc, Opts)).

%% @doc A push that leaves draws exactly the units signed into it, whatever
%% this node now thinks the peer charges, and they are counted as forwarded
%% to that peer.
chain_departure_draws_signed_units_test() ->
    Opts = chain_opts(),
    I = instance(Opts),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    A = new_id(),
    Far = new_id(),
    Loc = <<"https://peer.test:8443">>,
    lib_gas_ledger:cache_put(I, {peer, Loc}, payable, ?PEER_MS),
    lib_gas_ledger:cache_put(I, {peer_est, Loc, key(Far), <<"Go">>}, 200, ?PEER_MS),
    {{ok, _}, Root} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"400">> }),
    c_compute(Opts, A, 1, Root, 1),
    ?assertMatch({{ok, _}, _},
        c_hop(Opts, A, 1, <<"1">>, Far, #{ <<"gas-forward">> => <<"170">> },
            #{ <<"remote">> => true, <<"location">> => <<Loc/binary, "/", Far/binary, "~process@1.0/schedule">> })),
    ?assertEqual(?PRICE + 170, spent(Opts, W)),
    ?assertMatch(#{ <<"peers">> := #{ <<"forwarded">> := #{ Loc := 170 } } }, chains_json(Opts)).

%% @doc The node a push reaches holds exactly the units its sender signed
%% into it, from the clearing account it keeps for the key that signed it,
%% never from that key's balance here (paralith-mono LEDGERS_V3.md 12.3):
%% past them the grants made to the sending process pay, then a terminal
%% 402. Short of room the push waits for a settlement (402
%% `awaiting-settlement', retryable), and lands once one is credited. A push
%% whose units no signature commits holds one estimate, billed to its signer
%% as before; one that forwards less than the write costs here does not run.
chain_push_runs_on_forwarded_units_test() ->
    Opts = chain_opts(),
    Peer = ar_wallet:new(),
    Fan = ar_wallet:new(),
    [X, Y] = [new_id(), new_id()],
    Desk =
        fun(Clearing) ->
            set_desk(Opts,
                maps:merge(
                    #{ address(Peer) => #{ <<"d">> => #{ token(Opts) => 10000 },
                        <<"c">> => #{ token(Opts) => Clearing } } },
                    #{ address(Fan) => #{ <<"d">> => #{ token(Opts) => 1000 },
                        <<"g">> => #{ X => [1000, 0, null, 1] } } }),
                #{})
        end,
    Desk(100),
    Push = fun(Tags) -> maps:merge(#{ <<"from-process">> => new_id(), <<"from-slot">> => <<"1">>,
        <<"from-outbox-key">> => <<"1">> }, Tags) end,
    First = Push(#{ <<"gas-forward">> => <<"120">>, <<"gas-limit">> => <<"5000">> }),
    % 100 credited by settlements, 120 forwarded: it waits, never refused.
    ?assertMatch({{error, #{ <<"status">> := 402, <<"gas">> := <<"awaiting-settlement">>,
        <<"retry-after">> := <<"15">>, <<"room">> := 100, <<"needed">> := 120 }}, _},
        c_root(Opts, Peer, X, First)),
    ?assertEqual(0, clr_used(Opts, Peer)),
    % A settlement lands: the same push is admitted.
    Desk(1000),
    {{ok, _}, Root} = c_root(Opts, Peer, X, First),
    ?assertEqual(120, clr_used(Opts, Peer)),
    ?assertEqual(0, held(Opts, Peer)),
    c_compute(Opts, X, 1, Root, 1),
    {{ok, _}, H1} = c_hop(Opts, X, 1, <<"1">>, X, #{}, #{}),
    c_compute(Opts, X, 2, H1, 1),
    % 20 left: X's backer pays, never the sender's balance here.
    {{ok, _}, H2} = c_hop(Opts, X, 2, <<"1">>, X, #{}, #{}),
    ?assertEqual(?PRICE, spent(Opts, Fan)),
    c_compute(Opts, X, 3, H2, 1),
    ?assertEqual(0, spent(Opts, Peer)),
    ?assertEqual(120, clr_used(Opts, Peer)),
    lib_gas_chain:entry_done(X, 3, Opts),
    Sender = key(address(Peer)),
    ?assertMatch(#{ <<"peers">> := #{ <<"received">> := #{ Sender := 120 } } }, chains_json(Opts)),
    {ok, #{ <<"body">> := Settle }} = settlement(#{}, #{}, Opts),
    ?assertMatch(#{ <<"clearing">> := [#{ <<"account">> := Sender, <<"credited">> := 1000,
        <<"used">> := 120, <<"received">> := 120, <<"room">> := 880 }] }, hb_json:decode(Settle)),
    % Units no signature commits are no units: one estimate (one write
    % here), billed to the signer as before.
    Unsigned = hb_message:commit(Push(#{ <<"target">> => Y, <<"action">> => <<"Go">>, <<"n">> => new_id() }),
        #{ <<"priv-wallet">> => Peer }, <<"ans104@1.0">>),
    ?assertMatch({ok, _}, hook(<<"http">>, Unsigned#{ <<"gas-forward">> => <<"9000">> }, Y,
        #{ <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } }, Opts)),
    ?assertEqual(0, held(Opts, Peer)),
    ?assertEqual(?PRICE, spent(Opts, Peer)),
    % Less than the write costs here: refused, for good.
    ?assertMatch({{error, #{ <<"status">> := 402, <<"gas">> := <<"exhausted">> }}, _},
        c_root(Opts, Peer, new_id(), Push(#{ <<"gas-forward">> => <<"10">> }))).

%% @doc A settlement pays its own hop (bench, 2026-12-13: on a cold pair the
%% far desk's Credit-Notice waited on the clearing account it was to fill,
%% and `owed' grew 1000 -> 2000 with nothing landing). A push to this node's
%% desk carrying the next settlement for the key that signed it is held
%% against what it carries, in one step, on an empty clearing account; the
%% desk crediting it leaves the room exactly what it would have been. Only
%% the settlement the desk takes carries anything: another key's, the wrong
%% cumulative, a token the desk does not take, another process, or less
%% than the hop forwards, all still wait for room.
settlement_pays_its_own_hop_test() ->
    Opts = chain_opts(),
    Peer = ar_wallet:new(),
    Desk = desk_id(Opts),
    set_desk(Opts, #{}, #{}),
    Settle =
        fun(Target, From, Tags) ->
            c_root(Opts, Peer, Target, maps:merge(#{ <<"from-process">> => From, <<"from-slot">> => <<"1">>,
                <<"from-outbox-key">> => <<"1">>, <<"action">> => <<"Credit-Notice">>,
                <<"gas-forward">> => <<"120">>, <<"x-gas-settle">> => address(Peer),
                <<"quantity">> => <<"1000">>, <<"x-gas-cumulative">> => <<"1000">>,
                <<"sender">> => new_id(), <<"reference">> => <<"t1">> }, Tags))
        end,
    Waits = fun({Res, _}) ->
            ?assertMatch({error, #{ <<"status">> := 402, <<"gas">> := <<"awaiting-settlement">> }}, Res)
        end,
    Token = token(Opts),
    Waits(Settle(Desk, Token, #{ <<"x-gas-settle">> => address(ar_wallet:new()) })),
    Waits(Settle(Desk, Token, #{ <<"x-gas-cumulative">> => <<"2000">> })),
    Waits(Settle(Desk, new_id(), #{})),
    Waits(Settle(new_id(), Token, #{})),
    Waits(Settle(Desk, Token, #{ <<"quantity">> => <<"100">>, <<"x-gas-cumulative">> => <<"100">> })),
    Waits(Settle(Desk, Token, #{ <<"action">> => <<"Transfer">> })),
    ?assertEqual(0, clr_used(Opts, Peer)),
    % Cold: the first settlement is admitted on nothing but itself.
    {{ok, _}, _} = Settle(Desk, Token, #{}),
    ?assertEqual(120, clr_used(Opts, Peer)),
    ?assertEqual(0, held(Opts, Peer)),
    ?assertEqual(0, spent(Opts, Peer)),
    % The desk credits it: 880 left, as if it had landed first.
    set_desk(Opts, clearing(Opts, address(Peer), 1000), #{}),
    {ok, #{ <<"body">> := Body }} = settlement(#{}, #{}, Opts),
    ?assertMatch(#{ <<"clearing">> := [#{ <<"credited">> := 1000, <<"used">> := 120, <<"room">> := 880 }] },
        hb_json:decode(Body)),
    % The next one is the one past 1000; the same one again carries nothing.
    Waits(Settle(Desk, Token, #{ <<"x-gas-cumulative">> => <<"1000">>, <<"gas-forward">> => <<"5000">> })),
    {{ok, _}, _} = Settle(Desk, Token, #{ <<"x-gas-cumulative">> => <<"2000">>, <<"gas-forward">> => <<"1500">>,
        <<"reference">> => <<"t2">> }),
    ?assertEqual(1620, clr_used(Opts, Peer)),
    % A node that signs its pushes with an Ed25519 scheduling key (its display
    % form a committer URI) settles the same way (bench, 2026-12-13: every
    % rng settlement to paralith waited on room it was itself to fill).
    Ed = ar_wallet:new(?EDDSA_KEY_TYPE),
    EdAddr = hb_util:human_id(ar_wallet:to_address(Ed)),
    {{ok, _}, _} = c_root(Opts, Ed, Desk, #{ <<"from-process">> => Token, <<"from-slot">> => <<"1">>,
        <<"from-outbox-key">> => <<"1">>, <<"action">> => <<"Credit-Notice">>,
        <<"gas-forward">> => <<"120">>, <<"x-gas-settle">> => EdAddr,
        <<"quantity">> => <<"1000">>, <<"x-gas-cumulative">> => <<"1000">>,
        <<"sender">> => new_id(), <<"reference">> => <<"t1">> }),
    ?assertEqual(120, lib_gas_ledger:get(instance(Opts), {real, <<"clrused">>, key(EdAddr)}, 0)).

%% @doc An answer owed by a funded chain is never lost to the cap on what was
%% forwarded (RNG node, 2026-12-09 19:40: Loan Wolf v4's collateral payout to
%% the RNG token landed, and the token's Debit-Notice back to the market ended
%% `exhausted', 1000 units against the little the push had left). A Transfer
%% from home runs at the far node on the units home forwarded; the Credit-Notice
%% spends what is left; the Debit-Notice back to the market leaves carrying no
%% units, naming the slot it answers, and home pays it as a hop of the chain
%% that sent the Transfer: from that chain's payer, never a node's float. Fails
%% closed: an answer naming a slot that sent its sender nothing, or whose
%% `gas-origin' no signature commits, is refused; one whose payer cannot pay
%% ends, and nobody else pays for it.
chain_answer_goes_home_test() ->
    Home = chain_opts(),
    Far = chain_opts(#{ <<"gas-chain-default-writes">> => 20 }),
    [HI, FI] = [instance(Home), instance(Far)],
    [HomeKey, FarKey] = [maps:get(<<"priv-wallet">>, O) || O <- [Home, Far]],
    [W, Poor] = [ar_wallet:new(), ar_wallet:new()],
    HomeDesk =
        fun(PoorHas) ->
            set_desk(Home,
                maps:merge(deposit(Home, address(W), 1000),
                    maps:merge(deposit(Home, address(Poor), PoorHas), deposit(Home, address(FarKey), 10000))),
                #{})
        end,
    HomeDesk(1000),
    set_desk(Far, maps:merge(deposit(Far, address(HomeKey), 10000), clearing(Far, address(HomeKey), 10000)), #{}),
    [Market, Token, Recipient] = [new_id(), new_id(), new_id()],
    [LocHome, LocFar] = [<<"https://home.test:8443">>, <<"https://far.test:8443">>],
    [lib_gas_ledger:cache_put(I, {peer, Loc}, payable, ?PEER_MS) || {I, Loc} <- [{HI, LocFar}, {FI, LocHome}]],
    lib_gas_ledger:cache_put(HI, {peer_est, LocFar, key(Token), <<"Transfer">>}, 2 * ?PRICE, ?PEER_MS),
    At = fun(Loc, P) -> <<Loc/binary, "/", P/binary, "~process@1.0/schedule">> end,
    Leave = fun(Loc, P) -> #{ <<"remote">> => true, <<"location">> => At(Loc, P) } end,
    % Home: the payout's chain sends the Transfer with the far node's estimate.
    Send =
        fun(Payer, Slot) ->
            Before = spent(Home, Payer),
            {{ok, _}, Root} = c_root(Home, Payer, Market, #{ <<"gas-limit">> => integer_to_binary(3 * ?PRICE) }),
            c_compute(Home, Market, Slot, Root, 1),
            Transfer = lib_gas_chain:stamp(#{ <<"action">> => <<"Transfer">>, <<"from-process">> => Market,
                <<"from-slot">> => Slot }, Token, At(LocFar, Token), Home),
            ?assertMatch(#{ <<"gas-forward">> := <<"100">> }, Transfer),
            {{ok, _}, _} = c_hop(Home, Market, Slot, <<"1">>, Token, Transfer, Leave(LocFar, Token)),
            % It lands there: no longer in flight here.
            lib_gas_chain:entry_finished(Market, Slot, <<"1">>, false, Home),
            ?assertEqual(Before + 3 * ?PRICE, spent(Home, Payer))
        end,
    Send(W, 1),
    % Far: the push holds the 100 forwarded, from home's clearing account.
    Push = #{ <<"action">> => <<"Transfer">>, <<"from-process">> => Market, <<"from-slot">> => <<"1">>,
        <<"from-outbox-key">> => <<"1">>, <<"gas-forward">> => <<"100">> },
    {{ok, _}, Pushed} = c_root(Far, HomeKey, Token, Push),
    c_compute(Far, Token, 1, Pushed, 2),
    {{ok, _}, _} = c_hop(Far, Token, 1, <<"1">>, Recipient, #{ <<"action">> => <<"Credit-Notice">> }, #{}),
    ?assertEqual(0, spent(Far, HomeKey)),
    ?assertEqual(2 * ?PRICE, clr_used(Far, HomeKey)),
    % The Debit-Notice back to the market: a forward to home would be 20
    % writes, with nothing of the 100 left. It leaves with none, naming the
    % slot it answers; nothing the process wrote under that name survives.
    Entry = fun(Key) -> #{ <<"action">> => <<"Debit-Notice">>, <<"from-process">> => Token,
        <<"from-slot">> => 1, <<"from-outbox-key">> => Key, <<"Gas_Origin">> => <<"7">> } end,
    [Answer, Again, Other] =
        [lib_gas_chain:stamp(Entry(K), Market, At(LocHome, Market), Far) || K <- [<<"2">>, <<"2">>, <<"3">>]],
    ?assertMatch({{ok, _}, _}, c_hop(Far, Token, 1, <<"2">>, Market, Answer, Leave(LocHome, Market))),
    ?assertEqual(#{ <<"action">> => <<"Debit-Notice">>, <<"from-process">> => Token, <<"from-slot">> => 1,
        <<"from-outbox-key">> => <<"2">>, <<"gas-forward">> => <<"0">>, <<"gas-origin">> => <<"1">>,
        <<"gas-origin-key">> => <<"1">> }, Answer),
    % One hop, one answer: signed again it is the same; another entry back to
    % the market is a push like any other, on what is left of the forward.
    ?assertEqual(Answer, Again),
    ?assertMatch(#{ <<"gas-forward">> := <<"1000">> } = M when not is_map_key(<<"gas-origin">>, M), Other),
    ?assertEqual(0, spent(Far, HomeKey)),
    % Home: the answer, signed by the far node, is a hop of the chain that
    % sent the Transfer (released since): its payer pays, not the far float.
    Back = Answer#{ <<"from-slot">> => <<"1">>, <<"from-outbox-key">> => <<"2">> },
    {{ok, _}, Answered} = c_root(Home, FarKey, Market, Back),
    ?assertEqual(4 * ?PRICE, spent(Home, W)),
    ?assertEqual(0, spent(Home, FarKey)),
    c_compute(Home, Market, 2, Answered, 0),
    ?assertEqual(0, held(Home, W)),
    % A second message naming the same hop: one hop, one answer. It is a push
    % like any other, and forwards nothing: refused, for good.
    ?assertMatch({{error, #{ <<"status">> := 402, <<"gas">> := <<"exhausted">> }}, _},
        c_root(Home, FarKey, Market, Back)),
    % Naming a slot that sent the far process nothing: refused for now, never
    % for good (the deliverer retries a 503; nothing is drawn).
    ?assertMatch({{error, #{ <<"status">> := 503, <<"retry-after">> := _ }}, _},
        c_root(Home, FarKey, Market, Back#{ <<"gas-origin">> => <<"9">> })),
    % A `gas-origin' no signature commits names nothing.
    Unsigned = hb_message:commit(maps:remove(<<"gas-origin">>, Back#{ <<"target">> => Market, <<"n">> => new_id() }),
        #{ <<"priv-wallet">> => FarKey }, <<"ans104@1.0">>),
    ?assertMatch({error, #{ <<"status">> := 402 }}, hook(<<"http">>, Unsigned#{ <<"gas-origin">> => <<"1">> },
        Market, #{ <<"priv">> => #{ <<"hook-caller">> => <<"kernel">> } }, Home)),
    ?assertEqual(4 * ?PRICE, spent(Home, W)),
    ?assertEqual(0, spent(Home, FarKey)),
    % An answer that arrives after its hop's row is gone (kept a day, as
    % membership is): refused for now, never for good, and nothing drawn.
    Send(W, 5),
    Sent = [{real, <<"csent">>, key(Market), 5, key(Token)}, {real, <<"csenthop">>, key(Market), 5, <<"1">>}],
    [
        begin
            #{ <<"at">> := _ } = Row = lib_gas_ledger:get(HI, S, undefined),
            lib_gas_ledger:put(HI, S, Row#{ <<"at">> => erlang:system_time(millisecond) - 86400001 })
        end
    ||
        S <- Sent
    ],
    lib_gas_ledger:cache_delete(HI, chain_sweep),
    lib_gas_chain:sweep(HI, Home),
    ?assertEqual([undefined, undefined], [lib_gas_ledger:get(HI, S, undefined) || S <- Sent]),
    ?assertMatch({{error, #{ <<"status">> := 503 }}, _},
        c_root(Home, FarKey, Market, Back#{ <<"from-slot">> => <<"5">>, <<"gas-origin">> => <<"5">> })),
    ?assertEqual(7 * ?PRICE, spent(Home, W)),
    ?assertEqual(0, spent(Home, FarKey)),
    % A payer with nothing left past the Transfer: its answer ends, unpaid by anyone.
    Send(Poor, 3),
    HomeDesk(3 * ?PRICE),
    {Ended, _} = c_root(Home, FarKey, Market, Back#{ <<"from-slot">> => <<"3">>, <<"gas-origin">> => <<"3">> }),
    ?assertMatch({error, #{ <<"status">> := 402, <<"gas">> := <<"exhausted">> }}, Ended),
    ?assertEqual(3 * ?PRICE, spent(Home, Poor)),
    ?assertEqual(0, spent(Home, FarKey)),
    ?assertEqual(0, held(Home, Poor)).

%% @doc One hop, one answer: a hop is an outbox entry, not a slot. A vault slot
%% that pays out three Transfers to one token gets three Debit-Notices home,
%% each claiming its own hop (TRMcN, 2026-12-10 14:38 UTC: a payout batch's
%% answers were claimed by slot, the first took it, and 108 more were refused
%% for good, `short_forward'). An answer naming a hop that went elsewhere, or
%% no hop at all, is refused for now (503); one from a build that names no
%% outbox key is claimed by its slot, as before.
chain_answers_per_hop_test() ->
    Home = chain_opts(),
    Far = chain_opts(#{ <<"gas-chain-default-writes">> => 20, <<"gas-chain-refund">> => true }),
    [HI, FI] = [instance(Home), instance(Far)],
    [HomeKey, FarKey] = [maps:get(<<"priv-wallet">>, O) || O <- [Home, Far]],
    W = ar_wallet:new(),
    set_desk(Home, maps:merge(deposit(Home, address(W), 5000), deposit(Home, address(FarKey), 10000)), #{}),
    set_desk(Far, clearing(Far, address(HomeKey), 10000), #{}),
    [Vault, Token, Other] = [new_id(), new_id(), new_id()],
    [LocHome, LocFar] = [<<"https://home.test:8443">>, <<"https://far.test:8443">>],
    [lib_gas_ledger:cache_put(I, {peer, Loc}, payable, ?PEER_MS) || {I, Loc} <- [{HI, LocFar}, {FI, LocHome}]],
    lib_gas_ledger:cache_put(HI, {peer_est, LocFar, key(Token), <<"Transfer">>}, 2 * ?PRICE, ?PEER_MS),
    At = fun(Loc, P) -> <<Loc/binary, "/", P/binary, "~process@1.0/schedule">> end,
    Leave = fun(Loc, P) -> #{ <<"remote">> => true, <<"location">> => At(Loc, P) } end,
    Keys = [<<"1">>, <<"2">>, <<"3">>],
    % Home: one slot of the vault sends three Transfers to the token.
    {{ok, _}, Root} = c_root(Home, W, Vault, #{ <<"gas-limit">> => <<"1000">> }),
    c_compute(Home, Vault, 1, Root, 3),
    [{{ok, _}, _} = c_hop(Home, Vault, 1, K, Token,
        lib_gas_chain:stamp(#{ <<"action">> => <<"Transfer">>, <<"from-process">> => Vault,
            <<"from-slot">> => 1, <<"from-outbox-key">> => K }, Token, At(LocFar, Token), Home),
        Leave(LocFar, Token)) || K <- Keys],
    ?assertEqual(?PRICE + 3 * 2 * ?PRICE, spent(Home, W)),
    % Far: each push is a chain of its own, and its Debit-Notice its answer.
    Answers =
        [
            begin
                {{ok, _}, Pushed} = c_root(Far, HomeKey, Token, #{ <<"action">> => <<"Transfer">>,
                    <<"from-process">> => Vault, <<"from-slot">> => <<"1">>, <<"from-outbox-key">> => K,
                    <<"gas-forward">> => integer_to_binary(2 * ?PRICE) }),
                c_compute(Far, Token, N, Pushed, 1),
                Answer = lib_gas_chain:stamp(#{ <<"action">> => <<"Debit-Notice">>, <<"from-process">> => Token,
                    <<"from-slot">> => N, <<"from-outbox-key">> => <<"1">> }, Vault, At(LocHome, Vault), Far),
                % The answer is all that is left in flight of the push's
                % chain: it returns what the push did not use (100 - 50).
                ?assertMatch(#{ <<"gas-forward">> := <<"0">>, <<"gas-origin">> := <<"1">>,
                    <<"gas-origin-key">> := K, <<"gas-refund">> := <<"50">> }, Answer),
                ?assertEqual(Answer, lib_gas_chain:stamp(#{ <<"action">> => <<"Debit-Notice">>,
                    <<"from-process">> => Token, <<"from-slot">> => N, <<"from-outbox-key">> => <<"1">> },
                    Vault, At(LocHome, Vault), Far)),
                {{ok, _}, _} = c_hop(Far, Token, N, <<"1">>, Vault, Answer, Leave(LocHome, Vault)),
                Answer#{ <<"from-slot">> => integer_to_binary(N) }
            end
        ||
            {N, K} <- lists:zip([1, 2, 3], Keys)
        ],
    ?assertEqual(3 * ?PRICE, clr_used(Far, HomeKey)),
    % Home: all three come home, each paid by the payout's chain, and what
    % each returned is the payer's again, once per hop.
    [?assertMatch({{ok, _}, _}, c_root(Home, FarKey, Vault, A)) || A <- Answers],
    ?assertEqual(?PRICE + 3 * 2 * ?PRICE + 3 * ?PRICE, spent(Home, W)),
    ?assertEqual(3 * ?PRICE, credit(Home, W)),
    ?assertEqual(0, spent(Home, FarKey)),
    {ok, #{ <<"body">> := Owed }} = settlement(#{}, #{}, Home),
    FarSigner = address(HomeKey),
    ?assertMatch(#{ <<"owed">> := [#{ <<"node">> := LocFar, <<"account">> := FarSigner,
        <<"forwarded">> := 300, <<"refunded">> := 150, <<"owed">> := 150 }] }, hb_json:decode(Owed)),
    [First | _] = Answers,
    % A second answer to a hop already answered: refused for good.
    ?assertMatch({{error, #{ <<"status">> := 402, <<"gas">> := <<"exhausted">> }}, _},
        c_root(Home, FarKey, Vault, First)),
    ?assertEqual(3 * ?PRICE, credit(Home, W)),
    % A hop that never was, or that went to another process: not held here.
    ?assertMatch({{error, #{ <<"status">> := 503 }}, _},
        c_root(Home, FarKey, Vault, First#{ <<"gas-origin-key">> => <<"9">> })),
    ?assertMatch({{error, #{ <<"status">> := 503 }}, _},
        c_root(Home, FarKey, Vault, First#{ <<"from-process">> => Other })),
    % An answer from a build that names no outbox key: claimed by its slot.
    {{ok, _}, Root2} = c_root(Home, W, Vault, #{ <<"gas-limit">> => <<"1000">> }),
    c_compute(Home, Vault, 2, Root2, 1),
    {{ok, _}, _} = c_hop(Home, Vault, 2, <<"1">>, Token, #{ <<"gas-forward">> => integer_to_binary(2 * ?PRICE) },
        Leave(LocFar, Token)),
    Old = maps:remove(<<"gas-origin-key">>, First#{ <<"gas-origin">> => <<"2">> }),
    ?assertMatch({{ok, _}, _}, c_root(Home, FarKey, Vault, Old)),
    ?assertMatch({{error, #{ <<"status">> := 402 }}, _}, c_root(Home, FarKey, Vault, Old)),
    ?assertEqual(0, spent(Home, FarKey)).

%% @doc The worked example of paralith-mono LEDGERS_V3.md section 13: Alice's
%% Transfer on L1 (node P) pushes to L2 (node R), which credits Casino (node
%% U) and answers L1. Write price 50 everywhere; U quotes 100 for Casino, R
%% 150 for L2 (its slot and the onward forward), P holds 500 for L1. Alice
%% pays 250, all at home; P keeps 100, R 50 and U 100, and no node's own
%% balance pays any of it. R's clearing account for P is empty at first: the
%% push waits (402 `awaiting-settlement'), P's view says so, and it lands
%% once P's settlement is credited.
ledgers_v3_worked_example_test_() ->
    {timeout, 120, fun ledgers_v3_worked_example/0}.
ledgers_v3_worked_example() ->
    [P, R, U] = [chain_opts(#{ <<"gas-chain-default-writes">> => 20 }) || _ <- [1, 2, 3]],
    [PI, RI, UI] = [instance(O) || O <- [P, R, U]],
    [PKey, RKey, _] = [maps:get(<<"priv-wallet">>, O) || O <- [P, R, U]],
    Alice = ar_wallet:new(),
    [L1, L2, Casino, Vault] = [new_id(), new_id(), new_id(), new_id()],
    [LocP, LocR, LocU] = [<<"https://p.test:8443">>, <<"https://r.test:8443">>, <<"https://u.test:8443">>],
    At = fun(Loc, Proc) -> <<Loc/binary, "/", Proc/binary, "~process@1.0/schedule">> end,
    Leave = fun(Loc, Proc) -> #{ <<"remote">> => true, <<"location">> => At(Loc, Proc) } end,
    [lib_gas_ledger:cache_put(I, {peer, Loc}, payable, ?PEER_MS)
        || {I, Loc} <- [{PI, LocR}, {RI, LocU}, {RI, LocP}]],
    lib_gas_ledger:cache_put(PI, {peer_est, LocR, key(L2), <<"Transfer">>}, 150, ?PEER_MS),
    lib_gas_ledger:cache_put(RI, {peer_est, LocU, key(Casino), <<"Credit-Notice">>}, 100, ?PEER_MS),
    lib_gas_chain:update_estimate(PI, real, key(L1), <<"Transfer">>, new_id(), 250, []),
    set_desk(P, deposit(P, address(Alice), 1000), #{}),
    set_desk(R, #{}, #{}),
    set_desk(U, clearing(U, address(RKey), 100), #{}),
    % P: h0, Alice's signed Transfer, holds 500 and pays 50.
    {{ok, _}, H0} = c_root(P, Alice, L1, #{ <<"action">> => <<"Transfer">> }),
    ?assertEqual(450, held(P, Alice)),
    c_compute(P, L1, 1, H0, 1),
    % h1 leaves for R carrying 150, drawn from Alice's hold: owed to R.
    H1 = lib_gas_chain:stamp(#{ <<"action">> => <<"Transfer">>, <<"from-process">> => L1,
        <<"from-slot">> => 1, <<"from-outbox-key">> => <<"1">> }, L2, At(LocR, L2), P),
    ?assertMatch(#{ <<"gas-forward">> := <<"150">> }, H1),
    {{ok, _}, _} = c_hop(P, L1, 1, <<"1">>, L2, H1, Leave(LocR, L2)),
    ?assertEqual(200, spent(P, Alice)),
    % R: nothing settled yet, so h1 waits; P's view says it is waiting.
    Push = maps:merge(H1, #{ <<"from-slot">> => <<"1">> }),
    ?assertMatch({{error, #{ <<"status">> := 402, <<"gas">> := <<"awaiting-settlement">> }}, _},
        c_root(R, PKey, L2, Push)),
    lib_gas_chain:awaiting(At(LocR, L2), P),
    PSigner = address(PKey),
    ?assertMatch(#{ <<"owed">> := [#{ <<"node">> := LocR, <<"account">> := PSigner,
        <<"forwarded">> := 150, <<"owed">> := 150, <<"waiting">> := true }] }, settlement_json(P)),
    % P's settlement (GasSettle=P's key, Cumulative=150) is credited at R.
    set_desk(R, clearing(R, PSigner, 150), #{}),
    {{ok, _}, Pushed} = c_root(R, PKey, L2, Push),
    ?assertEqual(150, clr_used(R, PKey)),
    % R: the L2 slot (50) sends h2 to Casino on U (100) and answers L1.
    c_compute(R, L2, 1, Pushed, 2),
    H2 = lib_gas_chain:stamp(#{ <<"action">> => <<"Credit-Notice">>, <<"from-process">> => L2,
        <<"from-slot">> => 1, <<"from-outbox-key">> => <<"1">> }, Casino, At(LocU, Casino), R),
    ?assertMatch(#{ <<"gas-forward">> := <<"100">> }, H2),
    {{ok, _}, _} = c_hop(R, L2, 1, <<"1">>, Casino, H2, Leave(LocU, Casino)),
    lib_gas_chain:entry_finished(L2, 1, <<"1">>, false, R),
    Ans = lib_gas_chain:stamp(#{ <<"action">> => <<"Peer-Mark">>, <<"from-process">> => L2,
        <<"from-slot">> => 1, <<"from-outbox-key">> => <<"2">> }, L1, At(LocP, L1), R),
    % The hold is spent (50 + 100): nothing to return.
    ?assertEqual(#{ <<"action">> => <<"Peer-Mark">>, <<"from-process">> => L2, <<"from-slot">> => 1,
        <<"from-outbox-key">> => <<"2">>, <<"gas-forward">> => <<"0">>, <<"gas-origin">> => <<"1">>,
        <<"gas-origin-key">> => <<"1">> }, Ans),
    {{ok, _}, _} = c_hop(R, L2, 1, <<"2">>, L1, Ans, Leave(LocP, L1)),
    % U: h2 holds 100 from R's clearing account: Casino's slot and its hop.
    {{ok, _}, H2In} = c_root(U, RKey, Casino, maps:merge(H2, #{ <<"from-slot">> => <<"1">> })),
    c_compute(U, Casino, 1, H2In, 1),
    {{ok, _}, Last} = c_hop(U, Casino, 1, <<"1">>, Vault, #{}, #{}),
    c_compute(U, Vault, 1, Last, 0),
    % P: the answer is a hop of Alice's chain (50); h1 landed; quiet.
    {{ok, _}, Back} = c_root(P, RKey, L1, Ans#{ <<"from-slot">> => <<"1">> }),
    c_compute(P, L1, 2, Back, 0),
    lib_gas_chain:entry_finished(L1, 1, <<"1">>, false, P),
    lib_gas_chain:entry_finished(L2, 1, <<"2">>, false, R),
    ?assertEqual(250, spent(P, Alice)),
    ?assertEqual(0, held(P, Alice)),
    % Who keeps what: P 250 - 150 owed; R 150 - 100 owed; U 100.
    RSigner = address(RKey),
    ?assertMatch(#{ <<"owed">> := [#{ <<"owed">> := 150 }] }, settlement_json(P)),
    % What P's desk sends R's as `X-Gas-Cumulative', in each token it takes:
    % the 150 owed, and one settlement hop prepaid (twice the write price).
    #{ <<"owed">> := [#{ <<"cumulative">> := CumP }] } = settlement_json(P),
    ?assertEqual([250], maps:values(CumP)),
    ?assertMatch(#{ <<"owed">> := [#{ <<"node">> := LocU, <<"account">> := RSigner, <<"owed">> := 100 }],
        <<"clearing">> := [#{ <<"credited">> := 150, <<"used">> := 150, <<"room">> := 0 }] },
        settlement_json(R)),
    ?assertMatch(#{ <<"clearing">> := [#{ <<"credited">> := 100, <<"used">> := 100, <<"room">> := 0 }] },
        settlement_json(U)),
    % No node's own balance paid: no key of P, R or U spent anything.
    [?assertEqual(0, spent(O, K)) || O <- [P, R, U], K <- [PKey, RKey]].

%% @doc A settlement prepays its own hop, so nothing is left to chase (bench,
%% 2026-12-13: each settlement hop left a ~50 tail owed, settled by another
%% hop, forever). Owed 150 to R: the cumulative due is 150 plus one hop (twice
%% the write price, 100). The settlement hop forwards 60 and lands within it:
%% owed 210, and the cumulative due stays the 250 settled, so no further send.
%% A larger hop (120, past the 100 allowance) is caught up by one more round,
%% whose allowance is that hop: then nothing is due either.
settlement_prepays_its_own_hop_test_() ->
    {timeout, 60, fun() -> settlement_prepays(60, [250]), settlement_prepays(120, [250, 390]) end}.
settlement_prepays(Hop, Rounds) ->
    P = chain_opts(#{ <<"gas-chain-default-writes">> => 20 }),
    PI = instance(P),
    PSigner = address(maps:get(<<"priv-wallet">>, P)),
    Owner = ar_wallet:new(),
    [L1, L2, FarDesk] = [new_id(), new_id(), new_id()],
    % The desk's own token: what its `Gas.Settle' transfers.
    Token = token(P),
    LocR = <<"https://r.test:8443">>,
    At = fun(Proc) -> <<LocR/binary, "/", Proc/binary, "~process@1.0/schedule">> end,
    Leave = fun(Proc) -> #{ <<"remote">> => true, <<"location">> => At(Proc) } end,
    lib_gas_ledger:cache_put(PI, {peer, LocR}, payable, ?PEER_MS),
    lib_gas_ledger:cache_put(PI, {peer_est, LocR, key(L2), <<"Transfer">>}, 150, ?PEER_MS),
    lib_gas_ledger:cache_put(PI, {peer_est, LocR, key(FarDesk), <<"Credit-Notice">>}, Hop, ?PEER_MS),
    [lib_gas_chain:update_estimate(PI, real, key(Proc), <<"Transfer">>, new_id(), 500, [])
        || Proc <- [L1, Token]],
    set_desk(P, deposit(P, address(Owner), 100000), #{}),
    Owed = fun() -> [Row] = maps:get(<<"owed">>, settlement_json(P)), Row end,
    Due = fun() -> [C] = maps:values(maps:get(<<"cumulative">>, Owed())), C end,
    % 150 forwarded to R.
    {{ok, _}, H0} = c_root(P, Owner, L1, #{ <<"action">> => <<"Transfer">> }),
    c_compute(P, L1, 1, H0, 1),
    H1 = lib_gas_chain:stamp(#{ <<"action">> => <<"Transfer">>, <<"from-process">> => L1,
        <<"from-slot">> => 1, <<"from-outbox-key">> => <<"1">> }, L2, At(L2), P),
    {{ok, _}, _} = c_hop(P, L1, 1, <<"1">>, L2, H1, Leave(L2)),
    ?assertMatch(#{ <<"node">> := LocR, <<"account">> := PSigner, <<"owed">> := 150 }, Owed()),
    % Each round: the keeper settles what is due; the desk's transfer
    % pushes its Credit-Notice to R's desk, a hop of `Hop'.
    Settle =
        fun(Cumulative, Slot) ->
            {{ok, _}, R0} = c_root(P, Owner, Token, #{ <<"action">> => <<"Transfer">> }),
            c_compute(P, Token, Slot, R0, 1),
            Notice = lib_gas_chain:stamp(#{ <<"action">> => <<"Credit-Notice">>,
                <<"from-process">> => Token, <<"from-slot">> => Slot, <<"from-outbox-key">> => <<"1">>,
                <<"sender">> => desk_id(P), <<"x-gas-settle">> => PSigner,
                <<"x-gas-cumulative">> => integer_to_binary(Cumulative),
                <<"quantity">> => integer_to_binary(Cumulative) }, FarDesk, At(FarDesk), P),
            {{ok, _}, _} = c_hop(P, Token, Slot, <<"1">>, FarDesk, Notice, Leave(FarDesk))
        end,
    lists:foldl(
        fun(Expected, Slot) ->
            ?assertEqual(Expected, Due()),
            Settle(Expected, Slot),
            Slot + 1
        end, 1, Rounds),
    % Settled through the last round, and nothing more is due: the keeper sends nothing.
    Last = lists:last(Rounds),
    ?assertEqual(150 + Hop * length(Rounds), maps:get(<<"owed">>, Owed())),
    ?assert(maps:get(<<"owed">>, Owed()) =< Last),
    ?assertEqual(Last, Due()).

settlement_json(Opts) ->
    {ok, #{ <<"body">> := Body }} = settlement(#{}, #{}, Opts),
    hb_json:decode(Body).

%% @doc A hop that leaves draws its units once per entry, across a restart
%% that empties the hook's memory, and stays in flight until it lands or ends
%% (paralith-mono LEDGERS_V3.md 12.8 a6). Ended for good there (any status
%% but 200, 409 or a retryable one), what it forwarded goes back to the
%% chain's payer and is owed to nobody, and its +1 is closed once.
departure_once_and_closed_once_test() ->
    Opts = chain_opts(),
    I = instance(Opts),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000), #{}),
    [A, Far] = [new_id(), new_id()],
    Loc = <<"https://peer.test:8443">>,
    lib_gas_ledger:cache_put(I, {peer, Loc}, payable, ?PEER_MS),
    {{ok, _}, Root} = c_root(Opts, W, A, #{ <<"gas-limit">> => <<"600">> }),
    c_compute(Opts, A, 1, Root, 1),
    Leave = fun() ->
        c_hop(Opts, A, 1, <<"1">>, Far, #{ <<"gas-forward">> => <<"200">> },
            #{ <<"remote">> => true, <<"location">> => <<Loc/binary, "/", Far/binary, "~process@1.0/schedule">> })
    end,
    {{ok, _}, _} = Leave(),
    ?assertEqual(250, spent(Opts, W)),
    [CId] = lib_gas_ledger:select(I, [{{{real, <<"chain">>, '$1'}, '_'}, [], ['$1']}]),
    ?assertEqual(1, lib_gas_ledger:get(I, {real, <<"cfly">>, CId}, 0)),
    % The node restarts: the hook remembers nothing; the entry is signed
    % again and posted again. Nothing more is drawn.
    lib_gas_ledger:cache_delete(I, {conce, real, key(Far), {origin, key(A), 1, <<"1">>}}),
    {{ok, _}, _} = Leave(),
    ?assertEqual(250, spent(Opts, W)),
    ?assertEqual(1, lib_gas_ledger:get(I, {real, <<"cfly">>, CId}, 0)),
    ?assertMatch(#{ <<"owed">> := [#{ <<"forwarded">> := 200 }] }, settlement_json(Opts)),
    % Ended for good there (a 403): the 200 is the payer's again and owed to
    % nobody; the chain is quiet and released.
    lib_gas_chain:entry_finished(A, 1, <<"1">>, true, Opts),
    ?assertEqual(200, credit(Opts, W)),
    ?assertEqual(0, held(Opts, W)),
    ?assertMatch(#{ <<"owed">> := [#{ <<"forwarded">> := 0, <<"owed">> := 0 }] }, settlement_json(Opts)),
    ?assertEqual(undefined, lib_gas_ledger:get(I, {real, <<"chain">>, CId}, undefined)),
    % Finished again: closed once.
    lib_gas_chain:entry_finished(A, 1, <<"1">>, true, Opts),
    ?assertEqual(200, credit(Opts, W)).

%% @doc A spawn is estimated by its module: the first spawn of a module holds
%% two spawn prices, and once one is measured each holds what spawns of the
%% module cost, so a wallet holding two spawn prices spawns twice in a row
%% (paralith-mono LEDGERS_V3.md 12.8 c). `/balance' without a target says
%% what is held and what is spendable; a refusal names both and the amount
%% needed.
spawn_estimate_and_spendable_test() ->
    Opts = chain_opts(),
    SP = 1000,
    Prices = #{ <<"classes">> => #{ <<"write">> => ?PRICE, <<"spawn">> => SP },
        <<"welcome">> => #{ <<"writes">> => 0 } },
    [W, W2] = [ar_wallet:new(), ar_wallet:new()],
    set_desk(Opts, maps:merge(deposit(Opts, address(W), 2 * SP), deposit(Opts, address(W2), 2 * SP)),
        #{}, Prices),
    Module = new_id(),
    Spawn = fun(Wallet) ->
        P = new_id(),
        {Res, A} = c_root(Opts, Wallet, P, #{ <<"type">> => <<"Process">>, <<"module">> => Module }),
        {Res, P, A}
    end,
    {{ok, _}, P1, A1} = Spawn(W),
    ?assertEqual(SP, spent(Opts, W)),
    ?assertEqual(SP, held(Opts, W)),
    ?assertEqual(#{ <<"balance">> => SP, <<"held">> => SP, <<"spendable">> => 0 }, balance_json(Opts, W)),
    {{error, Refused}, _, _} = Spawn(W),
    ?assertMatch(#{ <<"status">> := 402, <<"spendable">> := 0, <<"held">> := SP,
        <<"needed">> := 2000 }, Refused),
    % Slot 0 runs with nothing more to pay: the module's spawns cost one price.
    c_compute(Opts, P1, 0, A1, 0),
    ?assertEqual(0, held(Opts, W)),
    {{ok, _}, _, _} = Spawn(W),
    % Measured: two spawns in a row on two spawn prices.
    {{ok, _}, _, _} = Spawn(W2),
    {{ok, _}, _, _} = Spawn(W2),
    ?assertEqual(2 * SP, spent(Opts, W2)).

balance_json(Opts, Wallet) ->
    {ok, #{ <<"body">> := Body }} =
        balance(#{}, #{ <<"request">> => write_req(Wallet, new_id()) }, Opts),
    hb_json:decode(Body).

%% @doc The `root' class: this node's carrier fee at AR/USD plus a margin,
%% in PUSD units, rounded up (paralith-mono LEDGERS_V3.md section 14: 34M
%% winston at $10/AR is 340 units, 408 with 20%). A desk can price a
%% `(process, Action)' at another class (a ledger's via-root move at
%% `root'); with no root price known such a write is refused for now (503),
%% never undercharged. The endorsement of a root operation a holder authored
%% is a `root' control; any other root operation's is a write.
root_class_test() ->
    ?assertEqual(340, lib_gas_chain:root_units(34000000, 10000000, 0)),
    ?assertEqual(408, lib_gas_chain:root_units(34000000, 10000000, 2000)),
    ?assertEqual(1, lib_gas_chain:root_units(1, 1, 0)),
    Opts = chain_opts(#{ <<"gas-root-usd-source">> => <<"http://127.0.0.1:1/none">>,
        <<"gateway">> => <<"http://127.0.0.1:1">> }),
    I = instance(Opts),
    W = ar_wallet:new(),
    Ledger = new_id(),
    Actions = #{ <<"actions">> => #{ Ledger => #{ <<"Move-Via-Root">> => <<"root">> } } },
    set_desk(Opts, deposit(Opts, address(W), 10000), #{}, Actions),
    ?assertMatch({{error, #{ <<"status">> := 503 }}, _},
        c_root(Opts, W, Ledger, #{ <<"action">> => <<"Move-Via-Root">> })),
    ?assertEqual(0, spent(Opts, W)),
    % The desk states a root price: it is used until a live one is known.
    set_desk(Opts, deposit(Opts, address(W), 10000), #{},
        Actions#{ <<"classes">> => #{ <<"write">> => ?PRICE, <<"root">> => 408 } }),
    {{ok, _}, _} = c_root(Opts, W, Ledger, #{ <<"action">> => <<"Move-Via-Root">> }),
    ?assertEqual(408, spent(Opts, W)),
    {{ok, _}, _} = c_root(Opts, W, Ledger, #{ <<"action">> => <<"Transfer">> }),
    ?assertEqual(408 + ?PRICE, spent(Opts, W)),
    lib_gas_ledger:cache_put(I, root_price, 500, 60000),
    ?assertEqual(500, lib_gas_chain:root_price(I, Opts)),
    Endorse = fun(Action) ->
        classify(#{ <<"method">> => <<"POST">>, <<"path">> => <<"/~bridge-attestor@1.0/root-endorse">>,
            <<"action">> => Action }, Opts)
    end,
    ?assertMatch(#{ class := <<"root">>, control := true }, Endorse(<<"Ledger-Enter">>)),
    ?assertMatch(#{ class := <<"root">> }, Endorse(<<"Transfer">>)),
    ?assertMatch(#{ class := <<"write">> }, Endorse(<<"Bridge-Mint">>)).

%% @doc The hook's once check reads the scheduler's own dedup index: an
%% outbox entry is indexed under the ID its admission computes, so the same
%% entry signed again is found already assigned and not charged again
%% (paralith-mono LEDGERS_V3.md 12.8 a2). The ID is the one
%% `dev_scheduler_admission:ids/2' computes for the same entry
%% (`admission_id_is_the_entry_not_the_signature_test' there).
already_assigned_by_admission_id_test() ->
    ?assertEqual(<<"4Z4WfN_7Dr9_FxwGeU5WK58YTkmybqgwDO1YqkAOpeg">>,
        lib_gas_chain:admission_id(<<"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA">>, 7, <<"2">>)),
    Opts = chain_opts(),
    [P, From] = [new_id(), new_id()],
    Msg = #{ <<"from-process">> => From, <<"from-slot">> => <<"3">>, <<"from-outbox-key">> => <<"1">> },
    ?assertNot(already_assigned(P, Msg, Opts)),
    Store = hb_opts:get(store, no_store, Opts),
    ok = hb_store:write(Store,
        #{ hb_path:to_binary([<<"~scheduler@1.0">>, <<"message-slots">>, P,
            lib_gas_chain:admission_id(From, 3, <<"1">>)]) => <<"5">> },
        Opts#{ <<"store-failure">> => throw }),
    ?assert(already_assigned(P, Msg, Opts)).

%% @doc A sweep visits each kind of row a batch at a time, from where it last
%% stopped, and runs again at the next tick until it has seen them all, so it
%% always finishes inside the tick's deadline: one that read every row at once
%% was killed on every tick on Paralith (2026-12-10, 3.35M chains in flight),
%% and nothing idle was ever parked or released. Here 12,000 idle chains with
%% a message in flight are parked over three sweeps, and a day later released
%% over three more, their holds back with their payers. The view of chains in
%% flight by process counts them.
chain_sweep_is_bounded_test_() ->
    {timeout, 300, fun chain_sweep_is_bounded/0}.
chain_sweep_is_bounded() ->
    Opts = chain_opts(),
    I = instance(Opts),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 1000000), #{}),
    Acc = key(address(W)),
    P = new_id(),
    N = 12000,
    Ago = fun(Ms) -> erlang:system_time(millisecond) - Ms end,
    CIds = [9000000000000000 + K || K <- lists:seq(1, N)],
    [
        begin
            lib_gas_ledger:put(I, {real, <<"chain">>, CId}, #{ <<"payer">> => address(W), <<"account">> => Acc,
                <<"process">> => key(P), <<"display">> => P, <<"action">> => <<"Go">>, <<"estimate">> => 50,
                <<"limit">> => 100, <<"reserved">> => true, <<"orphan">> => false, <<"class">> => <<"write">>,
                <<"capped">> => false, <<"unsigned">> => false, <<"origin">> => null, <<"origin-slot">> => null,
                <<"origin-key">> => null, <<"started">> => Ago(700000), <<"ended">> => null, <<"ended-at">> => null }),
            lib_gas_ledger:put(I, {real, <<"cleft">>, CId}, 50),
            lib_gas_ledger:put(I, {real, <<"cdrawn">>, CId}, 50),
            lib_gas_ledger:put(I, {real, <<"cfly">>, CId}, 1),
            lib_gas_ledger:put(I, {real, <<"cseen">>, CId}, Ago(600001))
        end
    ||
        CId <- CIds
    ],
    lib_gas_ledger:add(I, {real, <<"held">>, Acc}, 50 * N),
    {ok, #{ <<"body">> := View }} = chains(#{}, #{ <<"in-flight">> => <<"process">> }, Opts),
    ?assertMatch(#{ <<"chains">> := N, <<"held">> := 600000,
        <<"processes">> := [#{ <<"process">> := P, <<"chains">> := N, <<"parked">> := 0 }] },
        hb_json:decode(View)),
    Sweep =
        fun() ->
            lib_gas_ledger:cache_delete(I, chain_sweep),
            T0 = erlang:monotonic_time(millisecond),
            lib_gas_chain:sweep(I, Opts),
            erlang:monotonic_time(millisecond) - T0
        end,
    Parked = fun() -> length(lib_gas_ledger:select(I, [{{{real, <<"cpark">>, '_'}, '_'}, [], [true]}])) end,
    Times1 = [Sweep() || _ <- lists:seq(1, 3)],
    ?assertEqual(N, Parked()),
    ?assertEqual(0, held(Opts, W)),
    % A day later, parked and untouched: released.
    [lib_gas_ledger:put(I, {real, <<"cpark">>, CId}, Ago(86400001)) || CId <- CIds],
    Times2 = [Sweep() || _ <- lists:seq(1, 3)],
    ?assertEqual(0, length(lib_gas_ledger:select(I, [{{{real, <<"chain">>, '_'}, '_'}, [], [true]}]))),
    ?assertEqual(0, Parked()),
    % Every sweep stayed far inside the tick's deadline.
    ?assert(lists:max(Times1 ++ Times2) < 20000).

%% @doc A read or write of a process this node retired (`process-compute-deny')
%% is answered 410 at the request hook, before anything computes it; any other
%% request is priced as before.
retired_process_is_410_test() ->
    Opts0 = chain_opts(),
    set_desk(Opts0, #{}, #{}),
    Dead = new_id(),
    Opts = Opts0#{ <<"process-compute-deny">> => [Dead] },
    Est = fun(Path) -> p4_estimate(#{ <<"request">> => #{ <<"path">> => Path } }, Opts) end,
    ?assertMatch({error, #{ <<"status">> := 410 }}, Est(<<"/", Dead/binary, "~process@1.0/now/x">>)),
    ?assertMatch({error, #{ <<"status">> := 410 }}, Est(<<"/", Dead/binary, "/schedule">>)),
    ?assertMatch({ok, _}, Est(<<"/", (new_id())/binary, "~process@1.0/now/x">>)),
    ?assertMatch({ok, _}, Est(<<"/~meta@1.0/info">>)).

%% @doc At boot the node starts its ledger beside the listener (`boot/1'):
%% until it is up an unsigned read is served without it, and a write waits for
%% it alone.
boot_reads_do_not_wait_test() ->
    Opts = chain_opts(),
    ?assertEqual(undefined, lib_gas_ledger:running(Opts)),
    Read = #{ <<"request">> => #{ <<"path">> => <<"/x~process@1.0/now/y">>, <<"method">> => <<"GET">> } },
    ?assertEqual({ok, 0}, p4_estimate(Read, Opts)),
    ?assertEqual(undefined, lib_gas_ledger:running(Opts)),
    ok = boot(Opts),
    ?assertNotEqual(undefined, lib_gas_ledger:running(Opts)).

%% @doc A push that arrived with no signed units (from a node that signs none,
%% an older build) runs here on its hold, but nothing it sends may leave this
%% node, whatever it claims to forward: two such nodes would otherwise bounce a
%% message between them for ever, each paying the other's hold.
chain_unsigned_push_stays_here_test() ->
    % An estimate large enough that the hold alone would pay the departure.
    Opts = chain_opts(#{ <<"gas-chain-default-writes">> => 20 }),
    I = instance(Opts),
    Peer = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(Peer), 10000), #{}),
    [X, Far] = [new_id(), new_id()],
    Loc = <<"https://peer.test:8443">>,
    lib_gas_ledger:cache_put(I, {peer, Loc}, payable, ?PEER_MS),
    Push = #{ <<"from-process">> => new_id(), <<"from-slot">> => <<"1">>, <<"from-outbox-key">> => <<"1">> },
    {{ok, _}, Root} = c_root(Opts, Peer, X, Push),
    c_compute(Opts, X, 1, Root, 2),
    ?assertMatch({{ok, _}, _}, c_hop(Opts, X, 1, <<"1">>, X, #{}, #{})),
    ?assertMatch({{error, #{ <<"status">> := 402 }}, _},
        c_hop(Opts, X, 1, <<"2">>, Far, #{ <<"gas-forward">> => <<"100">> },
            #{ <<"remote">> => true, <<"location">> => <<Loc/binary, "/", Far/binary, "~process@1.0/schedule">> })),
    ?assertMatch(#{ <<"peers">> := #{ <<"forwarded">> := F } } when map_size(F) == 0, chains_json(Opts)),
    ?assertEqual(2 * ?PRICE, spent(Opts, Peer)).

%% @doc Rollback-safe: every row a chain run writes to the store holds only
%% atoms the build before chains already wrote. An older build reads rows back
%% with binary_to_term(.., [safe]), which refuses a new atom, and its ledger
%% would not start (found on the rollback test, 2026-12-05).
chain_rows_are_rollback_safe_test() ->
    lists:foreach(
        fun(Mode) ->
            [A, X] = [new_id(), new_id()],
            % In shadow the model in force charges a delivery to its sender's
            % owner, and these have none: it runs in shadow too, refusing nothing.
            Opts = chain_opts(#{ <<"gas-chain-mode">> => Mode,
                <<"gas-mode">> => case Mode of <<"shadow">> -> <<"shadow">>; _ -> <<"enforce">> end }),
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
    Opts = chain_opts(#{ <<"gas-chain-mode">> => <<"shadow">>, <<"gas-mode">> => <<"shadow">> }),
    W = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(W), 100), #{}),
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
    % The default hold is two writes and W has nothing more: the second hop
    % would end, and the chain's whole cost is still seen.
    First = Run(1),
    ?assertMatch(#{ <<"ended">> := <<"exhausted">>, <<"would-end-at">> := C, <<"would-draw">> := 150,
        <<"held">> := 2 * ?PRICE }, First),
    {ok, #{ <<"body">> := Est }} = estimate(#{}, #{ <<"process">> => A, <<"action">> => <<"Go">> }, Opts),
    ?assertMatch(#{ <<"estimate">> := 150 }, hb_json:decode(Est)),
    % Learned: the next chain holds twice 150 and runs to its end.
    set_desk(Opts, deposit(Opts, address(W), 10000), #{}),
    Second = Run(2),
    ?assertMatch(#{ <<"ended">> := null, <<"would-draw">> := 150, <<"held">> := 300 }, Second),
    #{ <<"by-action">> := [Row] } = chains_json(Opts),
    ?assertMatch(#{ <<"chains">> := 2, <<"max-drawn">> := 150, <<"beyond-units">> := 50 }, Row).
