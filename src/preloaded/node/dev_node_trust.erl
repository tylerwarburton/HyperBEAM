%%% @doc `node-trust@1.0': one signed summary of how this node trusts other
%%% nodes, so a map of the network can be built by asking the nodes rather
%%% than from a list someone keeps by hand.
%%%
%%% `GET /~node-trust@1.0/summary' answers a message committed with the
%%% node's key:
%%%
%%%   standard           `node-trust/1'
%%%   address            the node's key
%%%   scheduler-address  the key its processes are scheduled under
%%%   epoch              the `scheduler-admission' epoch
%%%   peers              `[{address, policy, location}]', one per scheduler key
%%%                      this node admits pushes from: `trusted' (taken as
%%%                      signed) or `verified' (recomputed from that
%%%                      scheduler's Arweave-confirmed schedule). A key that is
%%%                      not listed is `none'. `location' is where that
%%%                      scheduler's node answers, when configured.
%%%   scheduling         `{mode}': `open', or `owners' with `owners', the
%%%                      wallets whose processes this node schedules
%%%   push-miss-peers    the nodes it asks before treating a push as missing
%%%   gas                `{desk, node, mode, token, symbol}' when the node runs
%%%                      a gas desk; absent otherwise
%%%
%%% Every value is read from the node's own configuration as it stands: the
%%% summary stores nothing and cannot disagree with what the node enforces.
%%% A consumer reads a missing key as "not advertised".
-module(dev_node_trust).
-export([device_info/1, summary/3]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(STANDARD, <<"node-trust/1">>).

device_info(_) -> #{ exports => [<<"summary">>] }.

%% @doc The summary, signed by the node.
summary(_Base, _Req, Opts) ->
    {ok, hb_message:commit(view(Opts), Opts)}.

view(Opts) ->
    Admission = map_or_empty(hb_opts:get(<<"scheduler-admission">>, #{}, Opts)),
    Address = hb_opts:address(Opts),
    Base = #{
        <<"standard">> => ?STANDARD,
        <<"address">> => Address,
        <<"scheduler-address">> =>
            hb_util:bin(hb_opts:get(<<"scheduler-address">>, Address, Opts)),
        <<"epoch">> => hb_util:int(hb_maps:get(<<"epoch">>, Admission, 0, Opts)),
        <<"peers">> => peers(Admission, Opts),
        <<"scheduling">> => scheduling(Opts),
        <<"push-miss-peers">> =>
            [ hb_util:bin(P) || P <- list(hb_opts:get(<<"push-miss-peers">>, [], Opts), Opts) ]
    },
    case gas(Opts) of
        undefined -> Base;
        Gas -> Base#{ <<"gas">> => Gas }
    end.

%% @doc One row per admitted scheduler key, in configuration order.
peers(Admission, Opts) ->
    lists:filtermap(
        fun(Peer) when is_map(Peer) ->
                case hb_maps:get(<<"address">>, Peer, undefined, Opts) of
                    undefined -> false;
                    A ->
                        Row = #{
                            <<"address">> => hb_util:human_id(A),
                            <<"policy">> => policy(hb_maps:get(<<"policy">>, Peer, none, Opts))
                        },
                        {true,
                            case hb_maps:get(<<"location">>, Peer, undefined, Opts) of
                                undefined -> Row;
                                L -> Row#{ <<"location">> => hb_util:bin(L) }
                            end}
                end;
           (_) -> false
        end,
        list(hb_maps:get(<<"peers">>, Admission, [], Opts), Opts)
    ).

policy(<<"trusted">>) -> <<"trusted">>;
policy(<<"verified">>) -> <<"verified">>;
policy(_) -> <<"none">>.

%% @doc Who this node schedules for (`dev_scheduler_policy').
scheduling(Opts) ->
    Policy = map_or_empty(hb_opts:get(<<"scheduler-policy">>, #{}, Opts)),
    case hb_util:bin(hb_maps:get(<<"mode">>, Policy, <<"open">>, Opts)) of
        <<"owners">> ->
            #{
                <<"mode">> => <<"owners">>,
                <<"owners">> =>
                    [ hb_util:bin(O) || O <- list(hb_maps:get(<<"owners">>, Policy, [], Opts), Opts) ]
            };
        Mode -> #{ <<"mode">> => Mode }
    end.

%% @doc The gas desk, its node name and mode, and the token deposits pay in
%% (the first of the price table's `pay-order'), or `undefined' without a desk.
gas(Opts) ->
    case hb_opts:get(gas_desk, undefined, Opts) of
        undefined -> undefined;
        Desk ->
            Base = #{
                <<"desk">> => hb_util:bin(Desk),
                <<"node">> => hb_util:bin(hb_opts:get(gas_node_name, <<"node">>, Opts)),
                <<"mode">> => hb_util:bin(hb_opts:get(gas_mode, <<"shadow">>, Opts))
            },
            maps:merge(Base, pay_token(Opts))
    end.

pay_token(Opts) ->
    try dev_gas_ledger:prices(#{}, #{}, Opts) of
        {ok, #{ <<"body">> := Body }} ->
            case hb_json:decode(Body) of
                #{ <<"prices">> := #{ <<"pay-order">> := [T | _], <<"tokens">> := Tokens } } ->
                    Symbol =
                        case Tokens of
                            #{ T := #{ <<"symbol">> := S } } -> #{ <<"symbol">> => S };
                            _ -> #{}
                        end,
                    Symbol#{ <<"token">> => T };
                _ -> #{}
            end;
        _ -> #{}
    catch _:_ -> #{}
    end.

list(L, _Opts) when is_list(L) -> L;
list(M, Opts) when is_map(M) -> hb_util:message_to_ordered_list(M, Opts);
list(_, _) -> [].

map_or_empty(M) when is_map(M) -> M;
map_or_empty(_) -> #{}.

%%% Tests

-define(ADDR(C), binary:copy(<<C>>, 43)).

base_opts() ->
    #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => [] }.

summary_is_signed_by_the_node_test() ->
    Opts = base_opts(),
    {ok, Msg} = summary(#{}, #{}, Opts),
    ?assert(hb_message:verify(Msg, all, Opts)),
    ?assertEqual([hb_opts:committer(Opts)], hb_message:signers(Msg, Opts)),
    ?assertEqual(?STANDARD, hb_maps:get(<<"standard">>, Msg, undefined, Opts)).

unconfigured_node_advertises_nothing_it_does_not_do_test() ->
    Opts = base_opts(),
    V = view(Opts),
    Address = hb_opts:address(Opts),
    ?assertMatch(#{ <<"address">> := Address, <<"scheduler-address">> := Address,
        <<"peers">> := [], <<"epoch">> := 0, <<"push-miss-peers">> := [],
        <<"scheduling">> := #{ <<"mode">> := <<"open">> } }, V),
    ?assertNot(maps:is_key(<<"gas">>, V)).

peers_policy_and_scheduling_come_from_config_test() ->
    Opts = (base_opts())#{
        <<"scheduler-admission">> => #{ <<"epoch">> => 2, <<"peers">> => [
            #{ <<"address">> => ?ADDR($a), <<"policy">> => <<"trusted">>,
               <<"location">> => <<"https://a.example">> },
            #{ <<"address">> => ?ADDR($b), <<"policy">> => <<"verified">> },
            #{ <<"address">> => ?ADDR($c), <<"policy">> => <<"odd">> },
            #{ <<"policy">> => <<"trusted">> }
        ] },
        <<"scheduler-policy">> => #{ <<"mode">> => <<"owners">>, <<"owners">> => [?ADDR($o)] },
        <<"push-miss-peers">> => [<<"https://a.example">>]
    },
    V = view(Opts),
    ?assertEqual(2, maps:get(<<"epoch">>, V)),
    ?assertEqual([
        #{ <<"address">> => ?ADDR($a), <<"policy">> => <<"trusted">>, <<"location">> => <<"https://a.example">> },
        #{ <<"address">> => ?ADDR($b), <<"policy">> => <<"verified">> },
        #{ <<"address">> => ?ADDR($c), <<"policy">> => <<"none">> }
    ], maps:get(<<"peers">>, V)),
    ?assertEqual(#{ <<"mode">> => <<"owners">>, <<"owners">> => [?ADDR($o)] }, maps:get(<<"scheduling">>, V)),
    ?assertEqual([<<"https://a.example">>], maps:get(<<"push-miss-peers">>, V)).

gas_desk_is_advertised_when_configured_test() ->
    Opts = (base_opts())#{ <<"gas-desk">> => ?ADDR($d), <<"gas-node-name">> => <<"main">>,
        <<"gas-mode">> => <<"enforce">> },
    ?assertMatch(#{ <<"desk">> := _, <<"node">> := <<"main">>, <<"mode">> := <<"enforce">> },
        maps:get(<<"gas">>, view(Opts))).

served_over_http_test() ->
    Node = hb_http_server:start_node(#{ <<"priv-wallet">> => ar_wallet:new(),
        <<"scheduler-admission">> => #{ <<"epoch">> => 1, <<"peers">> => [
            #{ <<"address">> => ?ADDR($a), <<"policy">> => <<"trusted">> } ] } }),
    {ok, Res} = hb_http:get(Node, <<"/~node-trust@1.0/summary">>, #{}),
    ?assertEqual(?STANDARD, hb_maps:get(<<"standard">>, Res, undefined, #{})),
    [Peer] = hb_util:message_to_ordered_list(hb_maps:get(<<"peers">>, Res, [], #{}), #{}),
    ?assertEqual(<<"trusted">>, hb_maps:get(<<"policy">>, Peer, undefined, #{})).
