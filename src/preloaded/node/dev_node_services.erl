%%% @doc `node-services@1.0': the node's own background services, started by
%%% the node's `start' hook:
%%%
%%%     "on": { "start": { "device": "node-services@1.0" } }
%%%
%%% In order, on the node message that the hook carries:
%%%
%%%   1. the irreplaceable store (`hb_store_irreplaceable'): started, made the
%%%      scheduler's store and added, read-only, to the node's stores;
%%%   2. `outbox-delivery' advertised when the node has a durable store;
%%%   3. store retention (`hb_store_retention') and the cold store
%%%      (`hb_store_cold'), each only if its own option turns it on;
%%%   4. the delivery sweep (`process@1.0/deliveries') and the fingerprint
%%%      sweep (`scheduler@1.0/fingerprints'), for work owed from before a
%%%      restart;
%%%   5. the Arweave scheduler follower (`arweave-scheduler@1.0/follow'), when
%%%      an anchor is pinned.
%%%
%%% Each service is off unless its own options turn it on, so the handler
%%% changes nothing on a node that configures none of them.
%%%
%%% `start' is also reachable over HTTP. A node that is serving already has
%%% its `http-server' set, and for it `start' does nothing: only the hook,
%%% which runs before the server exists, starts services.
-module(dev_node_services).
-export([device_info/1, start/3]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

device_info(_) ->
    #{ exports => [<<"start">>] }.

%% @doc The node `start' hook: start the services and hand back the node
%% message, with its stores as the irreplaceable store leaves them.
start(_Base, Req, Opts) when is_map_key(<<"http-server">>, Opts) ->
    {ok, Req};
start(_Base, Req, Opts) ->
    % Store modules as atoms, whatever the config format gave.
    NodeMsg =
        advertise_delivery(
            hb_store_irreplaceable:node_message(
                hb_store:normalize_opts(
                    hb_maps:get(<<"body">>, Req, Opts, Opts)))),
    _ = hb_store_retention:maybe_start(NodeMsg),
    _ = hb_store_cold:maybe_start(NodeMsg),
    _ = start_delivery_sweep(NodeMsg),
    _ = start_fingerprint_sweep(NodeMsg),
    _ = start_arweave_follow(NodeMsg),
    {ok, Req#{ <<"body">> => NodeMsg }}.

%% @doc A node with a durable delivery store delivers the outbox of every
%% process it schedules itself, and answers a push with receipts
%% (`lib_process_delivery'). It says so at `/~meta@1.0/info/outbox-delivery',
%% which clients read to decide whether a push is a delivery or a wait.
%% The test is `lib_process_cache:delivery_store/1''s: a writable LMDB store.
advertise_delivery(NodeMsg) ->
    Stores =
        case hb_opts:get(<<"store">>, [], NodeMsg) of
            M when is_map(M) -> [M];
            L when is_list(L) -> L;
            _ -> []
        end,
    Durable =
        [ S || S = #{ <<"store-module">> := hb_store_lmdb } <- hb_store:normalize_stores(Stores),
               not is_map_key(<<"access">>, S),
               maps:get(<<"read-only">>, S, false) =/= true ],
    case Durable of
        [] -> NodeMsg;
        _ -> NodeMsg#{ <<"outbox-delivery">> => <<"durable">> }
    end.

%% @doc Once the node is up, start a deliverer for every process it schedules
%% that is owed an outbox delivery from before the restart
%% (`process@1.0/deliveries'). It runs in the background and never fails the
%% start.
start_delivery_sweep(NodeMsg) ->
    spawn(fun() ->
        timer:sleep(1000),
        try
            hb_ao:raw(
                <<"process@1.0">>,
                #{},
                #{ <<"path">> => <<"deliveries">> },
                NodeMsg#{ <<"process-delivery-sweep">> => true }
            )
        catch Class:Reason ->
            ?event(warning, {delivery_sweep_failed, {class, Class}, {reason, Reason}})
        end
    end).

%% @doc Once the node is up, start the server and uploader of every process
%% that joined the fingerprinted set and is owed a window
%% (`scheduler@1.0/fingerprints'): a restart between a durable mark and its
%% wake must not leave the process's verifiers waiting. In the background,
%% never failing the start.
start_fingerprint_sweep(NodeMsg) ->
    spawn(fun() ->
        timer:sleep(1000),
        try
            hb_ao:raw(
                <<"scheduler@1.0">>,
                #{},
                #{ <<"path">> => <<"fingerprints">> },
                NodeMsg#{ <<"scheduler-fingerprint-sweep">> => true }
            )
        catch Class:Reason ->
            ?event(warning, {fingerprint_sweep_failed, {class, Class}, {reason, Reason}})
        end
    end).

%% @doc Keep the node's Arweave index at the confirmed tip in the background,
%% and every process in `arweave-scheduler-follow-processes' computed to its
%% head (`arweave-scheduler@1.0/follow').
%% Without it the index advances only when something reads a schedule, one sync
%% budget per read, so a node nobody happens to query falls hours behind and its
%% `/now' serves an old state. Runs only when an anchor is pinned.
start_arweave_follow(NodeMsg) ->
    Interval = hb_util:int(
        hb_opts:get(arweave_scheduler_follow_ms, 30000, NodeMsg)),
    case hb_opts:get(arweave_scheduler_from_hash, not_found, NodeMsg) of
        not_found -> ok;
        _ when Interval =< 0 -> ok;
        _ -> spawn(fun() -> arweave_follow(Interval, NodeMsg) end)
    end.

arweave_follow(Interval, NodeMsg) ->
    timer:sleep(Interval),
    try
        hb_ao:raw(
            <<"arweave-scheduler@1.0">>,
            #{},
            #{ <<"path">> => <<"follow">> },
            NodeMsg
        )
    catch Class:Reason ->
        ?event(warning, {arweave_follow_failed, {class, Class}, {reason, Reason}})
    end,
    arweave_follow(Interval, NodeMsg).

%%% Tests

%% A node with none of the services configured gets its message back, with
%% its stores normalised and nothing else changed.
unconfigured_is_identity_test() ->
    Store = hb_test_utils:test_store(hb_store_fs, <<"node-services-none">>),
    NodeMsg = #{ <<"store">> => [Store], <<"arweave-scheduler-follow-ms">> => 0 },
    {ok, #{ <<"body">> := Res }} = start(#{}, #{ <<"body">> => NodeMsg }, NodeMsg),
    ?assertEqual(hb_store:normalize_opts(NodeMsg), Res).

%% The hook wires the irreplaceable store and advertises durable delivery.
hook_wires_stores_test() ->
    Main = hb_test_utils:test_store(hb_store_lmdb, <<"node-services-main">>),
    Irr = hb_test_utils:test_store(hb_store_lmdb, <<"node-services-irr">>),
    NodeMsg = #{
        <<"store">> => [Main],
        <<"irreplaceable-store">> => Irr,
        <<"arweave-scheduler-follow-ms">> => 0,
        <<"on">> => #{ <<"start">> => #{ <<"device">> => <<"node-services@1.0">> } }
    },
    {ok, #{ <<"body">> := Res }} =
        hb_hook:on(<<"start">>, #{ <<"body">> => NodeMsg }, NodeMsg),
    ?assertEqual(<<"durable">>, maps:get(<<"outbox-delivery">>, Res)),
    ?assertMatch([_], maps:get(<<"scheduler-store">>, Res)),
    ?assertMatch([_, #{ <<"access">> := [<<"read">>] }], maps:get(<<"store">>, Res)).

%% A serving node (its `http-server' is set) starts nothing when `start' is
%% called over HTTP: the request comes back as it was.
serving_node_starts_nothing_test() ->
    Irr = hb_test_utils:test_store(hb_store_lmdb, <<"node-services-http">>),
    Req = #{ <<"body">> => #{ <<"irreplaceable-store">> => Irr } },
    ?assertEqual({ok, Req}, start(#{}, Req, #{ <<"http-server">> => <<"id">> })).
