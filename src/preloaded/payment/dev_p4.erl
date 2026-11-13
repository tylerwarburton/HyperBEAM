%%% @doc The HyperBEAM core payment ledger. This module allows the operator to
%%% specify another device that can act as a pricing mechanism for transactions
%%% on the node, as well as orchestrating a payment ledger to calculate whether
%%% the node should fulfil services for users.
%%%
%%% The device requires the following node message settings in order to function:
%%%
%%% - `p4_pricing-device': The device that will estimate the cost of a request.
%%% - `p4_ledger-device': The device that will act as a payment ledger.
%%%
%%% The pricing device should implement the following keys:
%%% <pre>
%%%             `GET /estimate?type=pre|post&body=[...]&request=RequestMessage'
%%%             `GET /price?type=pre|post&body=[...]&request=RequestMessage'
%%% </pre>
%%% 
%%% The `body' key is used to pass either the request or response messages to the
%%% device. The `type' key is used to specify whether the inquiry is for a request
%%% (pre) or a response (post) object. Requests carry lists of messages that will
%%% be executed, while responses carry the results of the execution. The `price'
%%% key may return `infinity' if the node will not serve a user under any
%%% circumstances. Else, the value returned by the `price' key will be passed to
%%% the ledger device as the `amount' key.
%%%
%%% A ledger device should implement the following keys:
%%% <pre>
%%%             `POST /credit?message=PaymentMessage&request=RequestMessage'
%%%             `POST /charge?amount=PriceMessage&request=RequestMessage'
%%%             `GET /balance?request=RequestMessage'
%%% </pre>
%%%
%%% The `type' key is optional and defaults to `pre'. If `type' is set to `post',
%%% the charge must be applied to the ledger, whereas the `pre' type is used to
%%% check whether the charge would succeed before execution.
-module(dev_p4).
-specification("../../../specs/p4@1.0.md").
-export([request/3, response/3, balance/3]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%%% The default list of routes that should not be charged for. Each template
%%% is a regular expression that matches from the start of the path.
-define(DEFAULT_NON_CHARGABLE_ROUTES, [
    #{ <<"template">> => <<"^/~p4@1\\.0/balance$">> },
    #{ <<"template">> => <<"^/~p4@1\\.0/topup$">> },
    #{ <<"template">> => <<"^/~meta@1\\.0">> }
]).

%% The private key that p4's hooks give on their pricing requests.
-define(HOOK_PRIV, #{ <<"hook-caller">> => <<"kernel">> }).

%% @doc Estimate the cost of a transaction and decide whether to proceed with
%% a request. The default behavior if `pricing-device' or `p4_balances' are
%% not set is to proceed, so it is important that a user initialize them.
%% Only the node's request hook may call this key; a direct call is refused.
-spec request(
    #{ 'pricing-device' => binary(), 'ledger-device' => binary(), _ => _ },
    #{ request := #{ _ => _ }, body := [_], _ => _ },
    #{ _ => _ }
) -> {ok, #{ body := [_], _ => _ }} | {error, _}.
request(State, Raw, NodeMsg) ->
    case is_hook_caller(Raw, NodeMsg) of
        true -> admit_request(State, Raw, NodeMsg);
        false -> refuse_caller()
    end.

admit_request(State, Raw, NodeMsg) ->
    PricingDevice = hb_ao:get(<<"pricing-device">>, State, false, NodeMsg),
    LedgerDevice = hb_ao:get(<<"ledger-device">>, State, false, NodeMsg),
    % The hook body is already parsed; read it without decoding it again.
    Messages =
        hb_maps:get(
            <<"body">>, Raw, not_found, NodeMsg#{ <<"hashpath">> => ignore }
        ),
    Request = hb_ao:get(<<"request">>, Raw, NodeMsg),
    IsChargable = is_chargable_req(Request, NodeMsg),
    ?event(payment,
        {preprocess_with_devices,
            PricingDevice,
            LedgerDevice,
            {chargable, IsChargable}
        }
    ),
    case {IsChargable, (PricingDevice =/= false) and (LedgerDevice =/= false)} of
        {false, _} ->
            ?event(payment, non_chargable_route),
            {ok, Raw#{ <<"body">> => Messages }};
        {true, false} ->
            ?event(payment, {p4_pre_pricing_response, {error, <<"infinity">>}}),
            {ok, Raw#{ <<"body">> => Messages }};
        {true, true} ->
            PricingMsg = State#{ <<"device">> => PricingDevice },
            LedgerMsg = State#{ <<"device">> => LedgerDevice },
            PricingReq = #{
                <<"path">> => <<"estimate">>,
                <<"request">> => Request,
                <<"body">> => Messages,
                <<"priv">> => ?HOOK_PRIV
            },
            ?event({p4_pricing_request, {devmsg, PricingMsg}, {req, PricingReq}}),
            case hb_ao:resolve(PricingMsg, PricingReq, NodeMsg) of
                {ok, <<"infinity">>} ->
                    % The device states that under no circumstances should we
                    % proceed with the request.
                    ?event(payment, {p4_pre_pricing_response, {error, <<"infinity">>}}),
                    {error,
                        <<"Node will not service this request "
                            "under any circumstances.">>};
                {ok, 0} ->
                    % The device has estimated the cost of the request to be
                    % zero, so we proceed.
                    {ok, Raw#{ <<"body">> => Messages }};
                {error, Refusal = #{ <<"status">> := Status }}
                        when is_integer(Status), Status >= 400, Status < 500 ->
                    % The pricing device refuses the request for a reason it
                    % states (a retired process: 410): the caller is told.
                    {error, Refusal};
                {ok, Price} ->
                    % Only a priced request needs its payers. They are
                    % verified once, here, and handed on with the request in
                    % `priv/p4-payers' to the ledger and to the response
                    % hook, which no HTTP request can set.
                    Signers = payers(Request, NodeMsg),
                    Paying = hb_private:set(Request, <<"p4-payers">>, Signers, NodeMsg),
                    admit_priced(Price, Signers, Paying, Raw, Messages, LedgerMsg,
                        LedgerDevice, NodeMsg);
                {ErrType, Err} ->
                    % The device is unable to estimate the cost of the request,
                    % so we don't proceed.
                    ?event({p4_pricing_error, {type, ErrType}, {error, Err}}),
                    {error,
                        #{
                            <<"type">> => ErrType,
                            <<"body">> =>
                                <<"Could not estimate price of request.">>
                        }
                    }
            end
    end.

%% A request with several signers has no single account to charge, and is
%% refused. Otherwise the ledger is asked whether its signer can pay.
admit_priced(_Price, [_, _ | _], _Request, _Raw, _Messages, _LedgerMsg, _LedgerDevice, _NodeMsg) ->
    {error, #{
        <<"status">> => 422,
        <<"body">> => <<"Cannot charge a request with multiple signers.">>
    }};
admit_priced(Price, Signers, Request, Raw, Messages, LedgerMsg, LedgerDevice, NodeMsg) ->
    % We check the user's balance to see if they have enough funds to service
    % the request.
    BalanceReq = #{
        <<"path">> => <<"balance">>,
        <<"target">> =>
            case Signers of
                [Signer] -> Signer;
                [] -> <<"unknown">>
            end,
        <<"request">> => Request
    },
    LedgerReq = ledger_request(LedgerDevice, BalanceReq),
    ?event(payment, {p4_pre_pricing_estimate, Price}),
    Admitted = {ok, Raw#{ <<"body">> => Messages, <<"request">> => Request }},
    case hb_ao:resolve(LedgerMsg, LedgerReq, NodeMsg) of
        {ok, Sufficient} when Sufficient =:= true orelse Sufficient =:= <<"infinity">> ->
            % The ledger device has confirmed that the user has enough funds
            % for the request, so we proceed.
            ?event(payment, {p4_pre_ledger_response, {balance_check, guaranteed}}),
            Admitted;
        {ok, Balance} when Balance >= Price ->
            % The user has enough funds to service the request, so we proceed.
            ?event(payment, {p4_pre_ledger_response, {balance_check, sufficient}}),
            Admitted;
        {ok, Balance} ->
            % The user does not have enough funds to service the request, so
            % we don't proceed.
            ?event(payment, {insufficient_funds, {balance, Balance}, {price, Price}}),
            {error, #{
                <<"status">> => 402,
                <<"body">> => <<"Insufficient funds">>,
                <<"price">> => Price,
                <<"balance">> => Balance
            }};
        {error, Refusal = #{ <<"status">> := Status }}
                when is_integer(Status), Status >= 400, Status < 500 ->
            % The ledger refuses the request for a reason it states, such as a
            % replayed signed control: the caller is told that reason.
            ?event(payment, {p4_pre_ledger_refusal, Refusal}),
            {error, Refusal};
        {error, Error} ->
            % The ledger device is unable to process the request, so we don't
            % proceed.
            ?event(payment,
                {pre_ledger_validation, {error, Error}, {base, LedgerMsg}, {req, LedgerReq}}),
            {error, #{
                <<"status">> => 500,
                <<"body">> => <<"Error checking ledger balance.">>
            }}
    end.

%% @doc Postprocess the request after it has been fulfilled. Only the node's
%% response hook may call this key; a direct call is refused.
-spec response(
    #{ 'pricing-device' => binary(), 'ledger-device' => binary(), _ => _ },
    #{ request := #{ _ => _ }, body := _, _ => _ },
    #{ _ => _ }
) -> {ok, #{ body := _, _ => _ }} | {error, _}.
response(State, RawResponse, NodeMsg) ->
    case is_hook_caller(RawResponse, NodeMsg) of
        true -> charge_response(State, RawResponse, NodeMsg);
        false -> refuse_caller()
    end.

charge_response(State, RawResponse, NodeMsg) ->
    PricingDevice = hb_ao:get(<<"pricing-device">>, State, false, NodeMsg),
    LedgerDevice = hb_ao:get(<<"ledger-device">>, State, false, NodeMsg),
    Response =
        hb_ao:get(
            <<"body">>,
            RawResponse,
            NodeMsg#{ <<"hashpath">> => ignore }
        ),
    Request = hb_ao:get(<<"request">>, RawResponse, NodeMsg),
    ?event(payment, {post_processing_with_devices, PricingDevice, LedgerDevice}),
    ?event({response_hook, {request, Request}, {response, Response}}),
    case ((PricingDevice =/= false) and (LedgerDevice =/= false)) andalso
            is_chargable_req(Request, NodeMsg) of
        false ->
            {ok, #{ <<"body">> => Response }};
        true ->
            PricingMsg = State#{ <<"device">> => PricingDevice },
            LedgerMsg = State#{ <<"device">> => LedgerDevice },
            % The HTTP status of the result, when the server gives it, so that
            % a pricing device can leave a refused request unpriced.
            PricingReq =
                maps:merge(
                    #{
                        <<"path">> => <<"price">>,
                        <<"request">> => Request,
                        <<"body">> => Response,
                        <<"priv">> => ?HOOK_PRIV
                    },
                    maps:with([<<"status">>], RawResponse)
                ),
            ?event({post_pricing_request, PricingReq}),
            PricingRes =
                case hb_ao:resolve(PricingMsg, PricingReq, NodeMsg) of
                    {error, _Error} ->
                        % The pricing device is unable to give us a cost for
                        % the request, so we try to estimate it instead.
                        EstimateReq = PricingReq#{ <<"path">> => <<"estimate">> },
                        hb_ao:resolve(PricingMsg, EstimateReq, NodeMsg);
                    {ok, P} -> {ok, P}
                end,
            ?event(payment, {p4_post_pricing_response, PricingRes}),
            case PricingRes of
                {ok, 0} ->
                    % The pricing device has estimated the cost of the request
                    % to be zero, so we proceed.
                    {ok, #{ <<"body">> => Response }};
                {ok, Price} ->
                    % We have successfully determined the cost of the request,
                    % so we proceed to charge the user's account. We sign the
                    % request with the node's private key, as it is the node
                    % that is performing the charge, not the user.
                    ChargeReq =
                        ledger_request(
                            LedgerDevice,
                            (ledger_target(LedgerMsg, NodeMsg))#{
                                <<"path">> => <<"charge">>,
                                <<"quantity">> => Price,
                                <<"account">> =>
                                    case request_payers(Request, NodeMsg) of
                                        [Signer] -> Signer;
                                        Multiple -> Multiple
                                    end,
                                <<"recipient">> =>
                                    case hb_opts:get(p4_recipient, undefined, NodeMsg) of
                                        Addr when is_binary(Addr) ->
                                            hb_committer:uri(Addr, NodeMsg);
                                        _ ->
                                            case hb_opts:get(operator, undefined, NodeMsg) of
                                                undefined ->
                                                    <<"unknown">>;
                                                Operator ->
                                                    hb_committer:uri(
                                                        Operator,
                                                        NodeMsg
                                                    )
                                            end
                                    end,
                                <<"request">> => Request
                            }
                        ),
                    % A ledger in this VM is called as the kernel, as the
                    % hooks are; only a ledger that is a process (a Lua
                    % ledger that pushes the charge) needs it signed.
                    LedgerReq =
                        case signs_charge(LedgerDevice, State, NodeMsg) of
                            true -> hb_message:commit(ChargeReq, NodeMsg);
                            false -> ChargeReq#{ <<"priv">> => ?HOOK_PRIV }
                        end,
                    ?event(payment,
                        {post_charge,
                            {msg, LedgerMsg},
                            {req, LedgerReq}
                        }
                    ),
                    case hb_ao:resolve(LedgerMsg, LedgerReq, NodeMsg) of
                        {ok, _} ->
                            ?event(payment, {p4_post_ledger_response, {ok, Price}}),
                            % Return the original response.
                            {ok, #{ <<"body">> => Response }};
                        {error, Error} ->
                            ?event(payment, {p4_post_ledger_response, {error, Error}}),
                            % The charge failed, so we return the error from the
                            % ledger device.
                            {error, Error}
                    end;
                {error, PricingError} ->
                    % The pricing device is unable to process the request,
                    % so we don't proceed.
                    {error, PricingError}
            end
    end.

%% @doc Get the balance of a user in the ledger.
%%
%% A node may run several request hooks, so the P4 handler has to be selected
%% rather than assumed to be the only entry. P4 handlers carry a
%% `ledger-device'.
-spec balance(#{ _ => _ }, #{ _ => _ }, #{ _ => _ }) -> {ok, _} | {error, _}.
balance(_, Req, NodeMsg) ->
    case p4_handler(hb_hook:find(<<"request">>, NodeMsg), NodeMsg) of
        not_found ->
            {error, <<"No request hook found.">>};
        Handler ->
            LedgerDevice =
                hb_ao:get(<<"ledger-device">>, Handler, false, NodeMsg),
            LedgerMsg = Handler#{ <<"device">> => LedgerDevice },
            LedgerReq = #{
                <<"path">> => <<"balance">>,
                <<"request">> => Req
            },
            ?event({ledger_message, {ledger_msg, LedgerMsg}}),
            case hb_ao:resolve(LedgerMsg, LedgerReq, NodeMsg) of
                {ok, Balance} ->
                    {ok, Balance};
                {error, Error} ->
                    {error, Error}
            end
    end.

%% @doc The signers of a request whose signature covers its `path': a signer
%% pays only for a path that it signed.
path_signers(Request, NodeMsg) ->
    [
        Signer
    ||
        Signer <- hb_message:signers(Request, NodeMsg),
        lists:member(
            <<"path">>,
            hb_message:committed(
                Request,
                #{ <<"committers">> => [Signer] },
                NodeMsg
            )
        )
    ].

%% @doc A hook-only key runs only when the node's lifecycle hook calls it. The
%% server marks the hook request in a private key. A request over HTTP cannot
%% carry private keys.
is_hook_caller(Raw, NodeMsg) ->
    hb_private:get(<<"hook-caller">>, Raw, NodeMsg) =:= <<"kernel">>.

%% @doc The accounts that a request is charged to: the committers of its
%% commitments that are made with a private key and verify. A commitment's
%% `committer' is whatever its sender wrote, and an `hmac-*' commitment is
%% keyed by a secret rather than a key pair, so neither an unverified nor an
%% HMAC commitment names a payer. The algorithm is read from `type' or `alg'.
payers(Request, NodeMsg) when is_map(Request) ->
    Signed =
        case maps:get(<<"commitments">>, Request, #{}) of
            Commitments when is_map(Commitments) ->
                Request#{
                    <<"commitments">> =>
                        maps:filter(
                            fun(_ID, C) -> is_signature(C) end,
                            Commitments
                        )
                };
            _ -> Request#{ <<"commitments">> => #{} }
        end,
    [
        Signer
    ||
        Signer <- path_signers(Signed, NodeMsg),
        verifies(Signed, Signer, NodeMsg)
    ];
payers(_Request, _NodeMsg) ->
    [].

%% @doc The payers of a request this p4 admitted: verified once, by the
%% request hook, and carried in `priv/p4-payers'.
request_payers(Request, NodeMsg) ->
    case hb_private:get(<<"p4-payers">>, Request, not_found, NodeMsg) of
        Payers when is_list(Payers) -> Payers;
        _ -> payers(Request, NodeMsg)
    end.

verifies(Msg, Signer, NodeMsg) ->
    try hb_message:verify(Msg, [Signer], NodeMsg) =:= true
    catch _:_ -> false
    end.

%% @doc Whether a commitment is made with a private key: RSA-PSS, ECDSA,
%% Ed25519/EdDSA, or ANS-104's Ethereum and Solana signature types.
is_signature(Commitment) when is_map(Commitment) ->
    Alg =
        maps:get(
            <<"type">>,
            Commitment,
            maps:get(<<"alg">>, Commitment, undefined)
        ),
    is_binary(Alg) andalso is_signature_alg(string:lowercase(Alg));
is_signature(_) ->
    false.

is_signature_alg(<<"rsa-pss-", _/binary>>) -> true;
is_signature_alg(<<"ecdsa-", _/binary>>) -> true;
is_signature_alg(<<"ed25519", _/binary>>) -> true;
is_signature_alg(<<"eddsa", _/binary>>) -> true;
is_signature_alg(<<"ethereum">>) -> true;
is_signature_alg(<<"typed_ethereum">>) -> true;
is_signature_alg(<<"solana">>) -> true;
is_signature_alg(_) -> false.

refuse_caller() ->
    {error, #{
        <<"status">> => 401,
        <<"body">> => <<"Unauthorized caller.">>
    }}.

%% @doc The ledger's own ID, if its device gives one. A charge gives it as its
%% `target', so that no other ledger takes the charge.
ledger_target(LedgerMsg, NodeMsg) ->
    case hb_ao:resolve(LedgerMsg, <<"target">>, NodeMsg) of
        {ok, Target} -> #{ <<"target">> => Target };
        _ -> #{}
    end.
%% @doc Whether p4 signs its charge with the node's key. A signature is how a
%% ledger outside this VM trusts the charge, and it costs an RSA signature
%% per charged request, so p4 signs only for a Lua ledger (a script that
%% sends the charge to a ledger process) or when the handler sets
%% `charge-commit' to `true'. Any other ledger is called with
%% `priv/hook-caller => kernel', which an HTTP request cannot carry.
signs_charge(<<"lua@", _/binary>>, _State, _NodeMsg) -> true;
signs_charge(_LedgerDevice, State, NodeMsg) ->
    lists:member(hb_ao:get(<<"charge-commit">>, State, false, NodeMsg), [true, <<"true">>]).

%% @doc Prepare a request for the ledger. A `lua@5.3a' ledger reads an
%% Arweave committer as its address, so we convert the accounts in the request
%% to that form.
ledger_request(<<"lua@5.3a">>, Req) ->
    maps:map(
        fun(Key, Account)
                when Key =:= <<"target">>;
                    Key =:= <<"account">>;
                    Key =:= <<"recipient">> ->
            hb_util:committer_address(Account);
           (_Key, Value) ->
            Value
        end,
        Req
    );
ledger_request(_LedgerDevice, Req) ->
    Req.

%% @doc Pick the P4 handler out of the request hook list.
p4_handler([], _NodeMsg) ->
    not_found;
p4_handler(Handlers, NodeMsg) ->
    case lists:search(
        fun(Handler) ->
            hb_ao:get(<<"ledger-device">>, Handler, false, NodeMsg) =/= false
        end,
        Handlers
    ) of
        {value, Handler} -> Handler;
        false -> not_found
    end.

%% @doc The node operator may elect to make certain routes non-chargable, using
%% the `routes' syntax also used to declare routes in `router@1.0'. The routes
%% are matched against the path of the request without its query.
is_chargable_req(Req, NodeMsg) ->
    NonChargableRoutes =
        hb_opts:get(
            p4_non_chargable_routes,
            ?DEFAULT_NON_CHARGABLE_ROUTES,
            NodeMsg
        ),
    [Path | _] =
        binary:split(hb_maps:get(<<"path">>, Req, <<>>, NodeMsg), <<"?">>),
    Matches =
        hb_ao:raw(
            #{
                <<"device">> => <<"router@1.0">>,
                <<"routes">> => NonChargableRoutes
            },
            Req#{
                <<"path">> => <<"match">>,
                <<"route-path">> => Path
            },
            NodeMsg
        ),
    ?event(
        {
            is_chargable,
            {non_chargable_routes, NonChargableRoutes},
            {req, Req},
            {matches, Matches}
        }
    ),
    case Matches of
        {error, no_matching_route} -> true;
        _ -> false
    end.

%%% Tests

test_opts(Opts) ->
    test_opts(Opts, <<"faff@1.0">>).
test_opts(Opts, PricingDev) ->
    test_opts(Opts, PricingDev, <<"faff@1.0">>).
test_opts(Opts, PricingDev, LedgerDev) ->
    ProcessorMsg =
        #{
            <<"device">> => <<"p4@1.0">>,
            <<"pricing-device">> => PricingDev,
            <<"ledger-device">> => LedgerDev
        },
    Opts#{
        <<"on">> => #{
            <<"request">> => ProcessorMsg,
            <<"response">> => ProcessorMsg
        }
    }.

%% @doc Simple test of p4's capabilities with the `faff@1.0' device.
faff_test() ->
    GoodWallet = ar_wallet:new(),
    BadWallet = ar_wallet:new(),
    Node = hb_http_server:start_node(
       test_opts(
            #{
                <<"faff-allow-list">> =>
                    [hb_test_utils:committer(GoodWallet)]
            }
        )
    ),
    Req = #{
        <<"path">> => <<"//greeting">>,
        <<"greeting">> => <<"Hello, world!">>
    },
    GoodSignedReq = hb_message:commit(Req, #{ <<"priv-wallet">> => GoodWallet }),
    ?event({req, GoodSignedReq}),
    BadSignedReq = hb_message:commit(Req, #{ <<"priv-wallet">> => BadWallet }),
    ?event({req, BadSignedReq}),
    {ok, Res} = hb_http:get(Node, GoodSignedReq, #{}),
    ?event(payment, {res, Res}),
    ?assertEqual(<<"Hello, world!">>, Res),
    ?assertMatch({error, _}, hb_http:get(Node, BadSignedReq, #{})),
    % A free route inside the path does not make a request free.
    ?assertMatch(
        {error, <<"Node will not service", _/binary>>},
        hb_http:get(
            Node,
            Req#{ <<"path">> => <<"//greeting/~meta@1.0/info">> },
            #{}
        )
    ).

%% @doc Test P4 in the middle of a request hook pipeline.
multi_request_hook_test() ->
    Parent = self(),
    Wallet = ar_wallet:new(),
    Address = hb_test_utils:committer(Wallet),
    PassThrough = #{
        <<"device">> => #{
            <<"request">> => fun(_, HookReq, _) -> {ok, HookReq} end
        }
    },
    Processor = #{
        <<"device">> => <<"p4@1.0">>,
        <<"ledger-device">> => <<"simple-pay@1.0">>,
        <<"pricing-device">> => <<"simple-pay@1.0">>
    },
    Observer = #{
        <<"device">> => #{
            <<"request">> =>
                fun(_, HookReq, _) ->
                    Parent ! {p4_hook_request, HookReq},
                    {ok, HookReq}
                end
        }
    },
    Node = hb_http_server:start_node(
        #{
            <<"simple-pay-ledger">> => #{ Address => 7 },
            <<"on">> => #{
                <<"request">> => [PassThrough, Processor, Observer]
            }
        }
    ),
    SignedReq = hb_message:commit(
        #{ <<"path">> => <<"/~p4@1.0/balance">> },
        #{ <<"priv-wallet">> => Wallet }
    ),
    ?assertEqual({ok, 7}, hb_http:get(Node, SignedReq, #{})),
    receive
        {p4_hook_request, HookReq} ->
            Request = hb_ao:get(<<"request">>, HookReq, #{}),
            ?assertEqual(
                <<"/~p4@1.0/balance">>,
                hb_ao:get(<<"path">>, Request, #{})
            )
    after 1000 ->
        ?assert(false)
    end.

%% @doc Test that a non-chargable route is not charged for.
non_chargable_route_test() ->
    Wallet = ar_wallet:new(),
    Processor =
        #{
            <<"device">> => <<"p4@1.0">>,
            <<"ledger-device">> => <<"simple-pay@1.0">>,
            <<"pricing-device">> => <<"simple-pay@1.0">>
        },
    Node = hb_http_server:start_node(
        #{
            <<"p4-non-chargable-routes">> =>
                [
                    #{ <<"template">> => <<"/~p4@1.0/balance">> },
                    #{ <<"template">> => <<"/~meta@1.0/*/*">> }
                ],
            <<"on">> => #{
                <<"request">> => Processor,
                <<"response">> => Processor
            },
            <<"operator">> => hb:address()
        }
    ),
    Req = #{
        <<"path">> => <<"/~p4@1.0/balance">>
    },
    GoodSignedReq = hb_message:commit(Req, #{ <<"priv-wallet">> => Wallet }),
    Res = hb_http:get(Node, GoodSignedReq, #{}),
    ?event({res1, Res}),
    ?assertMatch({ok, 0}, Res),
    Req2 = #{ <<"path">> => <<"/~meta@1.0/info/operator">> },
    GoodSignedReq2 = hb_message:commit(Req2, #{ <<"priv-wallet">> => Wallet }),
    Res2 = hb_http:get(Node, GoodSignedReq2, #{}),
    ?event({res2, Res2}),
    OperatorAddress = hb_util:human_id(hb:address()),
    ?assertEqual({ok, OperatorAddress}, Res2),
    Req3 = #{ <<"path">> => <<"/~scheduler@1.0">> },
    BadSignedReq3 = hb_message:commit(Req3, #{ <<"priv-wallet">> => Wallet }),
    Res3 = hb_http:get(Node, BadSignedReq3, #{}),
    ?event({res3, Res3}),
    ?assertMatch({error, _}, Res3),
    % A free route in the query does not make a request free.
    ?assertMatch(
        {error, #{ <<"status">> := 402 }},
        hb_http:get(Node, <<"/~scheduler@1.0?x=/~meta@1.0/a/b">>, #{})
    ),
    % A wallet that signs twice is one signer, and its balance is too low.
    ?assertMatch(
        {error, #{ <<"status">> := 402 }},
        hb_http:get(
            Node,
            hb_message:commit(
                BadSignedReq3,
                #{ <<"priv-wallet">> => Wallet },
                #{ <<"device">> => <<"httpsig@1.0">>, <<"bundle">> => true }
            ),
            #{}
        )
    ),
    % A request signed by two wallets has no single account to charge.
    ?assertMatch(
        {error, #{ <<"status">> := 422 }},
        hb_http:get(
            Node,
            hb_message:commit(
                BadSignedReq3,
                #{ <<"priv-wallet">> => ar_wallet:new() }
            ),
            #{}
        )
    ).

%% @doc Ensure that Lua scripts can be used as pricing and ledger devices. Our
%% scripts come in two components:
%% 1. A `process' script which is executed as a persistent `local-process' on the
%%   node, and which maintains the state of the ledger. This process runs 
%%   `hyper-token.lua' as its base, then adds the logic of `hyper-token-p4.lua'
%%   to it. This secondary script implements the `charge' function that `p4@1.0'
%%   will call to charge a user's account.
%% 2. A `client' script, which is executed as a `p4@1.0' ledger device, which
%%   uses `~push@1.0' to send requests to the ledger `process'.
hyper_token_ledger_test_() ->
    {timeout, 60, fun hyper_token_ledger/0}.
hyper_token_ledger() ->
    % Create the wallets necessary and read the files containing the scripts.
    HostWallet = ar_wallet:new(),
    HostAddress = hb:address(HostWallet),
    OperatorWallet = ar_wallet:new(),
    OperatorAddress = hb:address(OperatorWallet),
    AliceWallet = ar_wallet:new(),
    AliceAddress = hb:address(AliceWallet),
    BobWallet = ar_wallet:new(),
    BobAddress = hb:address(BobWallet),
    LedgerName =
        <<"ledger-",
            (integer_to_binary(erlang:unique_integer([positive])))/binary
        >>,
    LedgerPath = <<"/~node-process@1.0/", LedgerName/binary>>,
    {ok, TokenScript} = file:read_file("scripts/hyper-token.lua"),
    {ok, ProcessScript} = file:read_file("scripts/hyper-token-p4.lua"),
    {ok, ClientScript} = file:read_file("scripts/hyper-token-p4-client.lua"),
    % Create the processor device, contains component (1): The script that 
    % pushes requests to the ledger `process'.
    Processor =
        #{
            <<"device">> => <<"p4@1.0">>,
            <<"ledger-device">> => <<"lua@5.3a">>,
            <<"pricing-device">> => <<"simple-pay@1.0">>,
            <<"module">> => #{
                <<"content-type">> => <<"text/x-lua">>,
                <<"name">> => <<"scripts/hyper-token-p4-client.lua">>,
                <<"body">> => ClientScript
            },
            <<"ledger-path">> => LedgerPath
        },
    % Start the node with the processor and the `local-process' ledger 
    % (component 2) running the `hyper-token.lua' and `hyper-token-p4.lua'
    % scripts. `hyper-token.lua' implements the core token ledger, while
    % `hyper-token-p4.lua' implements the `charge' function that `p4@1.0' will
    % call to charge a user's account upon charges. We initialize the ledger
    % with 100 tokens for Alice.
    Node =
        hb_http_server:start_node(
            #{
                <<"store">> => [hb_test_utils:test_store()],
                <<"priv-wallet">> => HostWallet,
                <<"p4-non-chargable-routes">> =>
                    [
                        #{
                            <<"template">> => <<"/~node-process@1.0/*">>
                        }
                    ],
                <<"on">> => #{
                    <<"request">> => Processor,
                    <<"response">> => Processor
                },
                <<"operator">> => OperatorAddress,
                <<"node-processes">> => #{
                    LedgerName => #{
                        <<"device">> => <<"process@1.0">>,
                        <<"execution-device">> => <<"lua@5.3a">>,
                        <<"scheduler-device">> => <<"scheduler@1.0">>,
                        <<"module">> => [
                            #{
                                <<"content-type">> => <<"text/x-lua">>,
                                <<"name">> => <<"scripts/hyper-token.lua">>,
                                <<"body">> => TokenScript
                            },
                            #{
                                <<"content-type">> => <<"text/x-lua">>,
                                <<"name">> => <<"scripts/hyper-token-p4.lua">>,
                                <<"body">> => ProcessScript
                            }
                        ],
                        <<"balance">> => #{ AliceAddress => 100 },
                        <<"admin">> => HostAddress
                        % <<"operator">> =>
                        %     hb_util:human_id(ar_wallet:to_address(HostWallet))
                    }
                }
            }
        ),
    % To start, we attempt a request from Bob, which should fail because he
    % has no tokens.
    Req = #{
        <<"path">> => <<"//greeting">>,
        <<"greeting">> => <<"Hello, world!">>
    },
    SignedReq = hb_message:commit(Req, #{ <<"priv-wallet">> => BobWallet }),
    Res = hb_http:get(Node, SignedReq, #{}),
    ?event({expected_failure, Res}),
    ?assertMatch({error, _}, Res),
    % We then move 50 tokens from Alice to Bob. The transfer gives the ledger's
    % signed ID as its `target'.
    {ok, LedgerID} =
        hb_http:get(Node, <<LedgerPath/binary, "/id?committers=all">>, #{}),
    {ok, TopupRes} =
        hb_http:post(
            Node,
            hb_message:commit(
                #{
                    <<"path">> => <<LedgerPath/binary, "/schedule">>,
                    <<"body">> =>
                        hb_message:commit(
                            #{
                                <<"path">> => <<"transfer">>,
                                <<"target">> => LedgerID,
                                <<"quantity">> => 50,
                                <<"recipient">> => BobAddress
                            },
                            #{ <<"priv-wallet">> => AliceWallet }
                        )
                },
                #{ <<"priv-wallet">> => HostWallet }
            ),
            #{}
        ),
    % We now attempt Bob's request again, which should succeed.
    ?event({topup_res, TopupRes}),
    ResAfterTopup = hb_http:get(Node, SignedReq, #{}),
    ?event({res_after_topup, ResAfterTopup}),
    ?assertMatch({ok, <<"Hello, world!">>}, ResAfterTopup),
    % We now check the balance of Bob. It should have been charged 2 tokens from
    % the 50 Alice sent him.
    {ok, Balances} =
        hb_http:get(
            Node,
            <<LedgerPath/binary, "/now/balance">>,
            #{}
        ),
    ?event(debug_charge, {balances, Balances}),
    ?assertMatch(48, hb_ao:get(BobAddress, Balances, #{})),
    % Finally, we check the balance of the operator. It should be 2 tokens,
    % the amount that was charged from Alice.
    ?assertMatch(2, hb_ao:get(OperatorAddress, Balances, #{})).

%% @doc A commitment names a payer only if it is a private-key signature that
%% verifies. `hb_message:signers/2' reads the `committer' field as written.
payers_need_verified_signature_test() ->
    Attacker = ar_wallet:new(),
    Victim = ar_wallet:new(),
    VictimURI = hb_test_utils:committer(Victim),
    Opts = #{ <<"priv-wallet">> => Attacker },
    Signed = hb_message:commit(#{ <<"path">> => <<"/x">> }, Opts),
    ?assertEqual(
        [hb_test_utils:committer(Attacker)],
        payers(Signed, Opts)
    ),
    #{ <<"commitments">> := Comms } = Signed,
    Rewrite =
        fun(Changes) ->
            Signed#{
                <<"commitments">> =>
                    maps:map(
                        fun(_, C = #{ <<"committer">> := _ }) ->
                                maps:merge(C, Changes);
                           (_, C) -> C
                        end,
                        Comms
                    )
            }
        end,
    % A signature whose committer is rewritten to the victim names the victim
    % to `signers', but does not verify.
    Forged = Rewrite(#{ <<"committer">> => VictimURI }),
    ?assert(lists:member(VictimURI, hb_message:signers(Forged, Opts))),
    ?assertEqual([], payers(Forged, Opts)),
    % The same, relabelled as an HMAC: never a payer.
    ForgedHMAC =
        Rewrite(#{ <<"committer">> => VictimURI, <<"type">> => <<"hmac-sha256">> }),
    ?assert(lists:member(VictimURI, hb_message:signers(ForgedHMAC, Opts))),
    ?assertEqual([], payers(ForgedHMAC, Opts)),
    % An HMAC keyed by the victim's public key verifies, but on this branch its
    % committer is the secret's own `hmac:secret:' URI, not the victim. Either
    % way it is not a payer.
    #{ <<"owner">> := VictimPub } = Victim,
    SecretID = hb_util:human_id(hb_crypto:sha256(VictimPub)),
    HMAC =
        hb_message:commit(
            #{ <<"path">> => <<"/x">> },
            Opts,
            #{
                <<"type">> => <<"hmac-sha256">>,
                <<"committer">> =>
                    #{
                        <<"device">> => <<"hmac@1.0">>,
                        <<"body">> => <<"secret:", SecretID/binary>>,
                        <<"priv">> => #{ <<"secret">> => VictimPub }
                    }
            }
        ),
    HMACSigners = hb_message:signers(HMAC, Opts),
    ?assertNot(lists:member(VictimURI, HMACSigners)),
    ?assertEqual([<<"hmac:secret:", SecretID/binary>>], HMACSigners),
    ?assertEqual([], payers(HMAC, Opts)),
    % A commitment that gives its algorithm as `alg' is read too.
    ?assert(is_signature(#{ <<"alg">> => <<"rsa-pss-sha512">> })),
    ?assert(is_signature(#{ <<"type">> => <<"ethereum">> })),
    ?assertNot(is_signature(#{ <<"alg">> => <<"hmac-sha256">> })),
    ?assertNot(is_signature(#{})).

%% @doc Over HTTP, a request that only an HMAC commitment keyed by the
%% victim's public key signs cannot spend the victim's account: on this branch
%% the node refuses it at ingress (it cannot verify a secret it does not hold),
%% and `payers/2' would not name the victim if it got that far.
hmac_request_is_not_charged_to_victim_test() ->
    Victim = ar_wallet:new(),
    VictimURI = hb_test_utils:committer(Victim),
    Processor =
        #{
            <<"device">> => <<"p4@1.0">>,
            <<"ledger-device">> => <<"simple-pay@1.0">>,
            <<"pricing-device">> => <<"simple-pay@1.0">>
        },
    Node = hb_http_server:start_node(
        #{
            <<"simple-pay-ledger">> => #{ VictimURI => 100 },
            <<"simple-pay-price">> => 10,
            <<"operator">> => hb:address(),
            <<"on">> => #{
                <<"request">> => Processor,
                <<"response">> => Processor
            }
        }
    ),
    #{ <<"owner">> := VictimPub } = Victim,
    SecretID = hb_util:human_id(hb_crypto:sha256(VictimPub)),
    HMACReq =
        hb_message:commit(
            #{ <<"path">> => <<"/~scheduler@1.0">> },
            #{ <<"priv-wallet">> => ar_wallet:new() },
            #{
                <<"type">> => <<"hmac-sha256">>,
                <<"committer">> =>
                    #{
                        <<"device">> => <<"hmac@1.0">>,
                        <<"body">> => <<"secret:", SecretID/binary>>,
                        <<"priv">> => #{ <<"secret">> => VictimPub }
                    }
            }
        ),
    ?assertMatch({error, _}, hb_http:get(Node, HMACReq, #{})),
    % The victim's own signed balance query shows nothing was spent.
    ?assertEqual(
        {ok, 100},
        hb_http:get(
            Node,
            hb_message:commit(
                #{ <<"path">> => <<"/~p4@1.0/balance">> },
                #{ <<"priv-wallet">> => Victim }
            ),
            #{}
        )
    ).

%% @doc The ledger sees the caller's IP in the request's private keys, and the
%% pricing device sees the HTTP status of the result.
ip_and_status_reach_devices_test() ->
    Parent = self(),
    Wallet = ar_wallet:new(),
    Device =
        #{
            <<"estimate">> => fun(_, _, _) -> {ok, 1} end,
            <<"price">> =>
                fun(_, Req, Opts) ->
                    Parent ! {price, hb_maps:get(<<"status">>, Req, none, Opts)},
                    {ok, 0}
                end,
            <<"balance">> =>
                fun(_, Req, Opts) ->
                    Request = hb_maps:get(<<"request">>, Req, #{}, Opts),
                    Parent ! {ip, hb_private:get(<<"ip">>, Request, none, Opts)},
                    {ok, true}
                end
        },
    Processor =
        #{
            <<"device">> => <<"p4@1.0">>,
            <<"ledger-device">> => Device,
            <<"pricing-device">> => Device
        },
    Node = hb_http_server:start_node(
        #{ <<"on">> => #{ <<"request">> => Processor, <<"response">> => Processor } }
    ),
    {ok, _} =
        hb_http:get(
            Node,
            hb_message:commit(
                #{
                    <<"path">> => <<"//greeting">>,
                    <<"greeting">> => <<"Hello, world!">>
                },
                #{ <<"priv-wallet">> => Wallet }
            ),
            #{}
        ),
    receive {ip, IP} -> ?assertEqual(<<"127.0.0.1">>, IP)
    after 1000 -> ?assert(false)
    end,
    receive {price, Status} -> ?assertEqual(200, Status)
    after 1000 -> ?assert(false)
    end,
    {Refused, _} =
        hb_http:get(
            Node,
            hb_message:commit(
                #{ <<"path">> => <<"/~p4@1.0/request">> },
                #{ <<"priv-wallet">> => Wallet }
            ),
            #{}
        ),
    ?assertNotEqual(ok, Refused),
    receive {ip, _} -> ok after 1000 -> ?assert(false) end,
    receive {price, Status2} -> ?assert(Status2 >= 400)
    after 1000 -> ?assert(false)
    end.

%% @doc A ledger in this VM is called as the kernel and the charge is not
%% signed; `charge-commit' (or a Lua ledger, `hyper_token_ledger_test_')
%% makes p4 sign it.
charge_signed_only_for_remote_ledgers_test() ->
    Parent = self(),
    Wallet = ar_wallet:new(),
    Device =
        #{
            <<"estimate">> => fun(_, _, _) -> {ok, 1} end,
            <<"balance">> => fun(_, _, _) -> {ok, true} end,
            <<"charge">> =>
                fun(_, Req, Opts) ->
                    Parent !
                        {charge,
                            hb_private:get(<<"hook-caller">>, Req, none, Opts),
                            hb_message:signers(Req, Opts)},
                    {ok, true}
                end
        },
    Charge =
        fun(Extra) ->
            Processor =
                Extra#{
                    <<"device">> => <<"p4@1.0">>,
                    <<"ledger-device">> => Device,
                    <<"pricing-device">> => Device
                },
            Node = hb_http_server:start_node(
                #{ <<"on">> => #{ <<"request">> => Processor, <<"response">> => Processor } }
            ),
            {ok, _} =
                hb_http:get(
                    Node,
                    hb_message:commit(
                        #{ <<"path">> => <<"//greeting">>, <<"greeting">> => <<"hi">> },
                        #{ <<"priv-wallet">> => Wallet }
                    ),
                    #{}
                ),
            receive {charge, Caller, Signers} -> {Caller, Signers}
            after 2000 -> timeout
            end
        end,
    ?assertEqual({<<"kernel">>, []}, Charge(#{})),
    ?assertMatch({none, [_]}, Charge(#{ <<"charge-commit">> => true })).

%% @doc p4 finds a priced request's payers once, and hands them on in
%% `priv/p4-payers' to the ledger's balance check and to its charge.
payers_handed_on_test() ->
    Parent = self(),
    Wallet = ar_wallet:new(),
    Payers = fun(Req, Opts) -> hb_private:get(<<"p4-payers">>, hb_maps:get(<<"request">>, Req, #{}, Opts), none, Opts) end,
    Device =
        #{
            <<"estimate">> => fun(_, _, _) -> {ok, 1} end,
            <<"balance">> =>
                fun(_, Req, Opts) -> Parent ! {balance, Payers(Req, Opts)}, {ok, true} end,
            <<"charge">> =>
                fun(_, Req, Opts) -> Parent ! {charge, Payers(Req, Opts)}, {ok, true} end
        },
    Processor =
        #{
            <<"device">> => <<"p4@1.0">>,
            <<"ledger-device">> => Device,
            <<"pricing-device">> => Device
        },
    Node = hb_http_server:start_node(
        #{ <<"on">> => #{ <<"request">> => Processor, <<"response">> => Processor } }
    ),
    {ok, _} =
        hb_http:get(
            Node,
            hb_message:commit(
                #{ <<"path">> => <<"//greeting">>, <<"greeting">> => <<"hi">> },
                #{ <<"priv-wallet">> => Wallet }
            ),
            #{}
        ),
    Expected = [hb_test_utils:committer(Wallet)],
    receive {balance, B} -> ?assertEqual(Expected, B) after 2000 -> ?assert(false) end,
    receive {charge, C} -> ?assertEqual(Expected, C) after 2000 -> ?assert(false) end.
