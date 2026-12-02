%%% @doc `gas-ledger@1.0': a `p4@1.0' pricing device and ledger device in one,
%%% that prices requests from a gas desk's published price table and charges
%%% them to balances held in ETS and written behind to the node's store.
%%%
%%% The desk is a process on the node. Every two seconds the device reads its
%%% published `prices', `accounts' and `pool' keys from the local process cache
%%% and rebuilds its index. A balance is what the desk says was deposited, plus
%%% the first-deposit match, minus what this node has charged. A charge never
%%% sends a message. See `specs/gas-ledger@1.0.md'.
-module(dev_gas_ledger).
-specification("../../../specs/gas-ledger@1.0.md").
-device_libraries([lib_gas_ledger, lib_meta, lib_process, lib_process_cache]).
-export([device_info/1]).
-export([estimate/3, price/3, balance/3, charge/3, topup/3, schedule/3]).
-export([account/3, pool/3, top/3, prices/3]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%% Basis points in one times multiplier.
-define(BP, 10000).
%% How long a missing `needs-key' answer is remembered, in milliseconds.
-define(NEEDS_KEY_RETRY_MS, 10000).
%% The most rows that `/top' returns.
-define(TOP_MAX, 500).

device_info(_) ->
    #{
        exports =>
            [
                <<"estimate">>, <<"price">>, <<"balance">>, <<"charge">>,
                <<"topup">>, <<"schedule">>, <<"account">>, <<"pool">>,
                <<"top">>, <<"prices">>
            ]
    }.

%%% p4 keys

%% @doc The price of a request before it runs, in PUSD units.
estimate(_Base, Req, Opts) ->
    case mode(Opts) of
        off -> {ok, 0};
        _ ->
            I = instance(Opts),
            {Price, _Quote} = price_request(I, request_of(Req, Opts), Opts),
            {ok, Price}
    end.

%% @doc The price of a request after it ran. A request whose result is not a
%% success (a refusal, or the scheduler's 409 for a message it already has)
%% costs nothing: that is what makes a replayed write free.
price(_Base, Req, Opts) ->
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
    end.

%% @doc A balance. With a `target' (p4's admission check), whether the
%% request's payer can cover its price: `true' if a grant or the welcome grant
%% covers it, else the payer's own balance, which p4 compares with the price.
%% In `shadow' mode the check always passes. Without a `target', the signer's
%% own balance.
balance(_Base, Req, Opts) ->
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
            Res = do_charge(Charge#{ <<"request">> => Request }, Opts),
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
            case context(I, ledger(Mode), Quote, Request, Opts) of
                #{ account := undefined } ->
                    {error, #{ <<"status">> => 400, <<"body">> => <<"No single signer.">> }};
                Ctx ->
                    case {Mode, pay(Ctx, Quantity)} of
                        {_, {ok, _}} -> {ok, true};
                        {shadow, {refused, _}} -> {ok, true};
                        {enforce, {refused, Reason}} ->
                            refused(I, enforce, Reason),
                            {error, #{
                                <<"status">> => 402,
                                <<"body">> => <<"Insufficient funds">>,
                                <<"price">> => Quantity,
                                <<"balance">> => own_balance(Ctx)
                            }}
                    end
            end
    end.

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

%% @doc The `on/schedule' hook: charge a message that is scheduled without
%% coming through p4. A `delivery' (a process's outbox) is charged to the
%% owner of the sending process; a `local' message to its signer. A message
%% that arrived over HTTP was priced by p4 already, and passes. The hook runs
%% before the scheduler refuses a duplicate, and a refused delivery is sent
%% again, so each message ID is charged once. Returns the hook request to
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
    Source = hb_maps:get(<<"source">>, Req, <<"local">>, Opts),
    Msg = hb_maps:get(<<"body">>, Req, #{}, Opts#{ <<"hashpath">> => ignore }),
    case {mode(Opts), Source, is_map(Msg)} of
        {off, _, _} -> {ok, Req};
        {_, <<"http">>, _} -> {ok, Req};
        {_, _, false} -> {ok, Req};
        {_, <<"delivery">>, true} ->
            I = instance(Opts),
            From = hb_maps:get(<<"from-process">>, Req, undefined, Opts),
            Exempt = [key(P) || P <- hb_opts:get(gas_exempt_processes, [], Opts)],
            case From =/= undefined andalso lists:member(key(From), Exempt) of
                true -> charge_scheduled(I, Req, Msg, exempt, Opts);
                false ->
                    Payer =
                        case From of
                            undefined -> undefined;
                            _ -> owner_of(I, hb_util:bin(From), Opts)
                        end,
                    charge_scheduled(I, Req, Msg, Payer, Opts)
            end;
        {_, _Local, true} ->
            I = instance(Opts),
            Payer =
                case payers(Msg, Opts) of
                    [Signer] ->
                        Display = hb_util:committer_address(Signer),
                        {Display, key(Display)};
                    _ -> undefined
                end,
            charge_scheduled(I, Req, Msg, Payer, Opts)
    end.

%% @doc Charge a scheduled message to `Payer' (`{Display, Key}'), at the
%% `write' price of its target. The node's own messages, exempt signers and
%% exempt processes are free; a message with no payer passes uncharged.
charge_scheduled(I, Req, Msg, Payer, Opts) ->
    Mode = mode(Opts),
    L = ledger(Mode),
    Prices = prices_of(I),
    Target = key(hb_maps:get(<<"process">>, Req, <<>>, Opts)),
    Quote0 = #{ class => <<"write">>, target => Target, msg => Msg, special => none },
    Special =
        case Payer of
            exempt -> exempt;
            undefined -> unattributed;
            {_, Key} ->
                case Key == node_key(Opts) orelse is_exempt_signer(Key, Opts) of
                    true -> exempt;
                    false when Prices == undefined -> no_prices;
                    false -> special(Prices, Quote0)
                end
        end,
    Quote = Quote0#{ special => Special },
    Price =
        case Special of
            none -> class_price(Prices, <<"write">>, Target);
            _ -> 0
        end,
    case Price of
        0 ->
            count_special(I, Quote),
            {ok, Req};
        _ ->
            {Display, Account} = Payer,
            % One charge per message ID, as a refused or duplicate message is
            % offered again.
            Once = {delivered, L, hb_message:id(Msg, signed, Opts)},
            ProcID = hb_maps:get(<<"process">>, Req, <<>>, Opts),
            case
                lib_gas_ledger:cache_insert_new(I, Once, hour()) andalso
                    not already_assigned(ProcID, Msg, Opts)
            of
                false -> {ok, Req};
                true ->
                    Ctx = (context(I, L, Quote, #{}, Opts))#{
                        account => Account,
                        display => Display,
                        welcome => false
                    },
                    case {Mode, pay(Ctx, Price)} of
                        {_, {ok, _}} -> {ok, Req};
                        {shadow, {refused, Reason}} ->
                            refused(I, shadow, Reason),
                            {ok, Req};
                        {enforce, {refused, Reason}} ->
                            lib_gas_ledger:cache_delete(I, Once),
                            refused(I, enforce, Reason),
                            {error, #{
                                <<"status">> => 402,
                                <<"body">> => <<"Insufficient funds">>,
                                <<"price">> => Price,
                                <<"balance">> => own_balance(Ctx),
                                <<"account">> => Display
                            }}
                    end
            end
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

%% @doc The owner of a process: the signer of its definition, as
%% `{Display, Key}', or `undefined'. Remembered once found.
owner_of(I, ProcID, Opts) ->
    case lib_gas_ledger:cache_get(I, {owner, key(ProcID)}) of
        {ok, Owner} -> Owner;
        not_found ->
            Owner =
                try hb_cache:read(ProcID, Opts) of
                    {ok, Proc} ->
                        case signature_signers(hb_cache:ensure_all_loaded(Proc, Opts), Opts) of
                            [Signer] ->
                                Display = hb_util:committer_address(Signer),
                                {Display, key(Display)};
                            _ -> undefined
                        end;
                    _ -> undefined
                catch _:_ -> undefined
                end,
            Owner =/= undefined andalso lib_gas_ledger:cache_put(I, {owner, key(ProcID)}, Owner),
            Owner
    end.

%%% Read endpoints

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
        <<"prices-version">> => prices_version(Prices)
    }).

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
    N = max(1, min(?TOP_MAX, int(hb_maps:get(<<"n">>, Req, 50, Opts)))),
    Since = hour() - 23,
    #{ usage := Usage } = I,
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
    Sorted = lists:sublist(lists:reverse(lists:keysort(2,
        [{Acc, S, W, D} || {Acc, {S, W, D}} <- maps:to_list(Totals)])), N),
    Prices = prices_of(I),
    json([
        #{
            <<"account">> => Display,
            <<"spent-24h">> => Spent,
            <<"writes-24h">> => Writes,
            <<"kind">> => account_kind(I, L, Prices, Acc)
        }
    ||
        {Acc, Spent, Writes, Display} <- Sorted
    ]).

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

today(I = #{ usage := Usage }, Acc) ->
    _ = I,
    DayStart = day() * 24,
    ets:foldl(
        fun({{H, A}, Spent, Writes, _}, {S, W}) when A =:= Acc, H >= DayStart ->
                {S + Spent, W + Writes};
           (_, SW) -> SW
        end,
        {0, 0},
        Usage
    ).

%%% Pricing

%% @doc Price a request: `{Price, Quote}', where the quote holds its class,
%% target process, the message it schedules, and whether it is exempt or free.
price_request(I, Request, Opts) ->
    Prices = prices_of(I),
    Quote0 = classify(Request, Opts),
    Payers = payers(Request, Opts),
    Quote = Quote0#{ payers => Payers },
    case Prices of
        undefined -> {0, Quote#{ special => no_prices }};
        _ ->
            Special =
                case Payers of
                    [Payer] ->
                        case is_exempt_signer(key(hb_util:committer_address(Payer)), Opts) of
                            true -> exempt;
                            false -> special(Prices, Quote)
                        end;
                    _ -> special(Prices, Quote)
                end,
            case Special of
                none ->
                    #{ class := Class, target := Target } = Quote,
                    {class_price(Prices, Class, Target), Quote#{ special => none }};
                _ -> {0, Quote#{ special => Special }}
            end
    end.

%% @doc Whether a write matches a `free' rule: its target process, its
%% `Action' and, if the rule names one, its `Recipient'.
special(#{ free := Rules }, #{ class := <<"write">>, target := Target, msg := Msg }) ->
    Opts = #{},
    Action = tag(<<"action">>, Msg, Opts),
    Recipient = key(tag(<<"recipient">>, Msg, Opts)),
    Free =
        lists:any(
            fun({P, A, R}) ->
                P =:= Target andalso A =:= Action andalso
                    (R =:= any orelse R =:= Recipient)
            end,
            Rules
        ),
    case Free of
        true -> free;
        false -> none
    end;
special(_, _) -> none.

class_price(Prices = #{ classes := Classes }, Class, Target) ->
    Base = maps:get(Class, Classes, 0),
    Multiplier = maps:get(Target, maps:get(processes, Prices), ?BP),
    ceil_div(Base * Multiplier, ?BP).

%% @doc The class of a request, its target process and the message it
%% schedules. A write is a `POST' that schedules a message, to `schedule' or
%% to `push' (which schedules its body, then pushes); a spawn is a write of a
%% `Process'. A `GET .../push&slot=N' schedules nothing: it waits for the
%% node's own delivery of an outbox, which the `on/schedule' hook charges to
%% the sending process's owner, so it is a read. The target comes from the
%% message's own signed `target', else from the process the path names, which
%% is where the scheduler puts a message without one.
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
%% that verify. An HMAC commitment never names a payer. Remembered for the
%% request's process, as p4 asks several keys about one request.
payers(Request, Opts) when is_map(Request) ->
    case maps:get(<<"commitments">>, Request, undefined) of
        Comms when is_map(Comms), map_size(Comms) > 0 ->
            CacheKey = {gas_ledger_payers, erlang:phash2(Comms)},
            case erlang:get(CacheKey) of
                undefined ->
                    Signed = only_signatures(Request),
                    Payers =
                        [
                            S
                        ||
                            S <- hb_message:signers(Signed, Opts),
                            verifies(Signed, S, Opts)
                        ],
                    erlang:put(CacheKey, Payers),
                    Payers;
                Payers -> Payers
            end;
        _ -> []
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

%% @doc The context of a charge: the ledger, prices, payer and request.
context(I, L, Quote, Request, Opts) ->
    {Display, Account} =
        case maps:get(payers, Quote, []) of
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
            lib_gas_ledger:usage_add(I, hour(), Acc, Display, Units),
            case L of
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
        metric(I, inc, gas_welcome_issued_total, []),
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
%% wallet, if there is one.
has_needed_key(_Ctx, #{ needs_key := undefined }) -> true;
has_needed_key(Ctx = #{ quote := Quote }, #{ needs_key := {Process, ProcessID, Template, Actions} }) ->
    % The write that creates the key (a `Join') may not need it.
    case Quote of
        #{ class := <<"write">>, target := Process, msg := Msg } when Actions =/= [] ->
            lists:member(tag(<<"action">>, Msg, #{}), Actions)
                orelse key_published(Ctx, ProcessID, Template);
        _ -> key_published(Ctx, ProcessID, Template)
    end.

key_published(#{ i := I, account := Acc, display := Display, opts := Opts }, Process, Template) ->
    Now = erlang:system_time(millisecond),
    case lib_gas_ledger:cache_get(I, {needs_key, Acc}) of
        {ok, true} -> true;
        {ok, {false, Until}} when Until > Now -> false;
        _ ->
            Key = binary:replace(Template, <<"{address}">>, Display, [global]),
            Found =
                try lib_process_cache:latest(Process, [], Opts#{ <<"hashpath">> => ignore }) of
                    {ok, _, State} when is_map(State) ->
                        lists:any(
                            fun(K) -> maps:is_key(K, State) end,
                            lists:usort([Key, string:lowercase(Key)])
                        );
                    _ -> false
                catch _:_ -> false
                end,
            lib_gas_ledger:cache_put(I, {needs_key, Acc},
                case Found of
                    true -> true;
                    false -> {false, Now + ?NEEDS_KEY_RETRY_MS}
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
                            {
                                key(field(<<"process">>, NK, <<>>)),
                                hb_util:bin(field(<<"process">>, NK, <<>>)),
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
        free =>
            [
                {
                    key(field(<<"process">>, Rule, <<>>)),
                    hb_util:bin(field(<<"action">>, Rule, <<>>)),
                    case field(<<"recipient">>, Rule, null) of
                        null -> any;
                        R -> key(R)
                    end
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
    Mode =/= off andalso (catch apply_matches(I, ledger(Mode))),
    set_gauges(I, Mode),
    ok.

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
    case lib_process_cache:latest(Desk, [], ReadOpts) of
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
    Accounts = as_map(published(<<"accounts">>, State, Opts)),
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
            case lib_gas_ledger:desk_get(I, refreshed_at, undefined) of
                undefined -> ok;
                At -> catch prometheus_gauge:set(gas_desk_refresh_age_seconds, (now_ms() - At) / 1000)
            end;
        _ -> ok
    end.

%%% Values

%% @doc The form an account or process ID is compared in: the address of an
%% Arweave committer URI, lowercased. A published map may have lowercased its
%% keys on the way, so both sides are lowercased.
key(undefined) -> undefined;
key(null) -> undefined;
key(V) when is_binary(V) -> string:lowercase(hb_util:committer_address(V));
key(V) -> key(hb_util:bin(V)).

%% @doc A tag of a message, matching its name with `-' and `_' removed and
%% case ignored, as the name may arrive either way.
tag(Name, Msg, _Opts) when is_map(Msg) ->
    Want = norm_name(Name),
    case [V || {K, V} <- maps:to_list(Msg), is_binary(K), norm_name(K) == Want] of
        [V | _] when is_binary(V) -> V;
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

%% p4's charge: estimate, admission, then the node-signed charge.
p4_charge(Request, Opts) ->
    case estimate(#{}, #{ <<"request">> => Request }, Opts) of
        {ok, 0} -> {ok, free};
        {ok, Price} ->
            case admit(Request, Opts) of
                {ok, true} -> kernel_charge(Request, Price, Opts);
                {ok, B} when is_integer(B), B >= Price -> kernel_charge(Request, Price, Opts);
                {ok, B} -> {error, #{ <<"status">> => 402, <<"balance">> => B }}
            end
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
                #{ <<"path">> => <<"/", Target/binary, "~process@1.0/schedule">>,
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
    ?assertEqual({ok, 0}, admit(ForgedHMAC, Opts)),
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
    Write = fun() -> p4_charge(write_req(A, new_id()), Opts) end,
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
    ?assertMatch({error, #{ <<"status">> := 402 }}, p4_charge(write_req(B, new_id()), Opts)).

%% @doc The welcome grant: `writes' writes once, paid by the pool, limited by
%% IP, IPv6 /48 and node-hour, and only with the `needs-key' -- except for the
%% write that creates the key.
welcome_grant_test() ->
    Opts = test_opts(#{}),
    Token = token(Opts),
    set_desk(Opts, #{}, #{ Token => 100000 }),
    New = ar_wallet:new(),
    Target = new_id(),
    W = fun(Wallet, IP) -> p4_charge(write_req(Wallet, Target, #{}, IP), Opts) end,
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
    ?assertMatch({error, #{ <<"status">> := 402 }}, p4_charge(NoIP, Opts)),
    % The node-hour limit.
    Opts2 = test_opts(#{}),
    set_desk(Opts2, #{}, #{ token(Opts2) => 100000 },
        #{ <<"welcome">> => #{ <<"writes">> => 1, <<"per-ip-day">> => 5,
            <<"per-v6-48-day">> => 5, <<"per-node-hour">> => 2 } }),
    W2 = fun(IP) -> p4_charge(write_req(ar_wallet:new(), Target, #{}, IP), Opts2) end,
    ?assertEqual({ok, true}, W2(<<"10.0.1.1">>)),
    ?assertEqual({ok, true}, W2(<<"10.0.1.2">>)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, W2(<<"10.0.1.3">>)),
    % An empty pool gives no welcome.
    Opts3 = test_opts(#{}),
    set_desk(Opts3, #{}, #{}),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        p4_charge(write_req(ar_wallet:new(), Target), Opts3)).

%% @doc With `needs-key', a wallet without the published key gets no welcome,
%% except for a write to the key's process whose action is in `actions'.
welcome_needs_key_test() ->
    Opts = test_opts(#{}),
    Game = new_id(),
    NeedsKey =
        #{ <<"welcome">> =>
            #{ <<"writes">> => 3, <<"per-ip-day">> => 10, <<"per-v6-48-day">> => 10,
                <<"per-node-hour">> => 300,
                <<"needs-key">> =>
                    #{ <<"process">> => Game, <<"key">> => <<"player-{address}">>,
                        <<"actions">> => [<<"Join">>] } } },
    set_desk(Opts, #{}, #{ token(Opts) => 100000 }, NeedsKey),
    Player = ar_wallet:new(),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        p4_charge(write_req(Player, Game), Opts)),
    ?assertMatch({error, #{ <<"status">> := 402 }},
        p4_charge(write_req(Player, new_id(), #{ <<"action">> => <<"Join">> }), Opts)),
    ?assertEqual({ok, true},
        p4_charge(write_req(Player, Game, #{ <<"action">> => <<"Join">> }), Opts)),
    ?assertEqual({ok, true}, p4_charge(write_req(Player, Game), Opts)),
    % A wallet whose key the game publishes qualifies for any write.
    Known = ar_wallet:new(),
    {ok, _} =
        lib_process_cache:write(Game, 1,
            #{ <<"player-", (address(Known))/binary>> => <<"{}">> }, Opts),
    ?assertEqual({ok, true}, p4_charge(write_req(Known, new_id()), Opts)).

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

%% @doc A `free' rule lets a wallet with nothing top up; a read is free and a
%% signed read costs its class.
free_rule_and_classes_test() ->
    Opts = test_opts(#{}),
    Token = token(Opts),
    set_desk(Opts, #{}, #{}),
    Broke = ar_wallet:new(),
    TopUp = write_req(Broke, Token, #{ <<"action">> => <<"Transfer">>, <<"recipient">> => desk_id(Opts) }),
    ?assertEqual({ok, 0}, estimate(#{}, #{ <<"request">> => TopUp }, Opts)),
    ?assertEqual({ok, free}, p4_charge(TopUp, Opts)),
    Elsewhere = write_req(Broke, Token, #{ <<"action">> => <<"Transfer">>, <<"recipient">> => new_id() }),
    ?assertEqual({ok, ?PRICE}, estimate(#{}, #{ <<"request">> => Elsewhere }, Opts)),
    SignedRead =
        hb_message:commit(#{ <<"path">> => <<"/x~process@1.0/now">> }, #{ <<"priv-wallet">> => Broke }),
    ?assertEqual({ok, 1}, estimate(#{}, #{ <<"request">> => SignedRead }, Opts)),
    ?assertEqual({ok, 0}, estimate(#{}, #{ <<"request">> => #{ <<"path">> => <<"/x/now">> } }, Opts)),
    % An unsigned GET push waits for the node's own delivery: a read, free.
    PushRead = #{ <<"path">> => <<"/", (new_id())/binary, "~process@1.0/push&slot=3">>, <<"method">> => <<"GET">> },
    ?assertEqual({ok, 0}, estimate(#{}, #{ <<"request">> => PushRead }, Opts)),
    Spawn =(write_req(Broke, new_id(), #{ <<"type">> => <<"Process">> })),
    ?assertEqual({ok, 1000000}, estimate(#{}, #{ <<"request">> => Spawn }, Opts)),
    % Exempt signers are free.
    Exempt = test_opts(#{ <<"gas-exempt-signers">> => [address(Broke)] }),
    set_desk(Exempt, #{}, #{}),
    ?assertEqual({ok, 0}, estimate(#{}, #{ <<"request">> => Elsewhere }, Exempt)),
    % A per-process multiplier.
    Heavy = new_id(),
    set_desk(Opts, #{}, #{}, #{ <<"processes">> => #{ Heavy => 15000 } }),
    ?assertEqual({ok, 75},
        estimate(#{}, #{ <<"request">> => write_req(Broke, Heavy) }, Opts)).

%% @doc A request that did not succeed, such as the scheduler's 409 for a
%% message it already has, is priced 0.
replay_costs_nothing_test() ->
    Opts = test_opts(#{}),
    A = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(A), 1000), #{}),
    Req = write_req(A, new_id()),
    ?assertEqual({ok, ?PRICE}, price(#{}, #{ <<"request">> => Req, <<"status">> => 200 }, Opts)),
    ?assertEqual({ok, 0}, price(#{}, #{ <<"request">> => Req, <<"status">> => 409 }, Opts)),
    ?assertEqual({ok, 0}, price(#{}, #{ <<"request">> => Req, <<"status">> => 500 }, Opts)).

%% @doc Shadow mode never refuses and never touches real balances; enforce
%% refuses with 402.
shadow_and_enforce_test() ->
    Opts = test_opts(#{ <<"gas-mode">> => <<"shadow">> }),
    A = ar_wallet:new(),
    Broke = ar_wallet:new(),
    set_desk(Opts, deposit(Opts, address(A), ?PRICE), #{}),
    ?assertEqual({ok, true}, p4_charge(write_req(A, new_id()), Opts)),
    ?assertEqual({ok, true}, p4_charge(write_req(A, new_id()), Opts)),
    ?assertEqual({ok, true}, p4_charge(write_req(Broke, new_id()), Opts)),
    ?assertEqual(0, spent(Opts, A, real)),
    ?assertEqual(?PRICE, spent(Opts, A, shadow)),
    ?assertMatch(#{ <<"mode">> := <<"shadow">> }, account_json(Opts, A)),
    Enforce = Opts#{ <<"gas-mode">> => <<"enforce">> },
    ?assertEqual({ok, true}, p4_charge(write_req(A, new_id()), Enforce)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, p4_charge(write_req(A, new_id()), Enforce)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, p4_charge(write_req(Broke, new_id()), Enforce)),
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
    ?assertEqual({ok, true}, p4_charge(write_req(A, new_id()), Opts)),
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
    [{ok, true} = p4_charge(write_req(A, new_id()), Opts) || _ <- lists:seq(1, 3)],
    New = ar_wallet:new(),
    {ok, true} = p4_charge(write_req(New, new_id()), Opts),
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
    [{ok, true} = p4_charge(write_req(A, new_id()), Opts) || _ <- lists:seq(1, 7)],
    ?assertMatch({error, _}, p4_charge(write_req(A, new_id()), Opts)),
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
    {Price, Quote} = price_request(I, Request, Opts),
    case pay(context(I, real, Quote, Request, Opts), Price) of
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
    % HTTP was charged by p4; the node's own local messages are free; a local
    % message is charged to its signer.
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
%% process's schedule through p4: charged once, a replay is a free 409, and an
%% unfunded wallet gets 402.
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
            % With the `on/schedule' hook point, a message that came over
            % HTTP is not charged a second time by the hook.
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
    ?assertMatch(
        {error, #{ <<"status">> := 402 }},
        Post(hb_message:commit(#{ <<"target">> => PID, <<"data">> => <<"x">> },
            #{ <<"priv-wallet">> => Broke }, <<"ans104@1.0">>))
    ),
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
    {Price, Quote} = price_request(I, Req, Opts),
    Ctx0 = context(I, real, Quote, Req, Opts),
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

