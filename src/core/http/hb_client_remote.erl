-module(hb_client_remote).
%% AO-Core API and HyperBEAM Built-In Devices
-export([resolve/4, routes/2, add_route/3]).
%% Arweave node API
-export([arweave_timestamp/0]).
%% Arweave bundling and data access API
-export([upload/2, upload/3]).
%% Tests
-include_lib("eunit/include/eunit.hrl").
-include("include/hb.hrl").

%%% AO-Core API and HyperBEAM Built-In Devices

%% @doc Resolve a message pair on a remote node.
%% The message pair is first transformed into a singleton request, by
%% prefixing the keys in both messages for the path segment that they relate to,
%% and then adjusting the "Path" field from the second message.
resolve(Node, Base, Req, Opts) ->
    TABM2 =
        hb_ao:set(
            #{
                <<"path">> => hb_ao:get(<<"path">>, Req, <<"/">>, Opts),
                <<"2.path">> => unset
            },
        prefix_keys(<<"2.">>, Req, Opts),
        Opts#{ <<"hashpath">> => ignore }
    ),
    hb_http:post(
        Node,
        hb_maps:merge(prefix_keys(<<"1.">>, Base, Opts), TABM2, Opts),
        Opts
    ).

prefix_keys(Prefix, Message, Opts) ->
    hb_maps:fold(
        fun(Key, Val, Acc) ->
            hb_maps:put(<<Prefix/binary, Key/binary>>, Val, Acc, Opts)
        end,
        #{},
		hb_ao:normalize_keys(Message, Opts),
		Opts
    ).

routes(Node, Opts) ->
    resolve(Node,
        #{
            <<"device">> => <<"Router@1.0">>
        },
        #{
            <<"path">> => <<"routes">>,
            <<"method">> => <<"GET">>
        },
        Opts
    ).

add_route(Node, Route, Opts) ->
    resolve(Node,
        Route#{
            <<"device">> => <<"Router@1.0">>
        },
        #{
            <<"path">> => <<"routes">>,
            <<"method">> => <<"POST">>
        },
        Opts
    ).


%%% Arweave node API

%% @doc Grab the latest block information from the Arweave gateway node, as
%% `{ok, {Timestamp, Height, Hash}}', or `{error, RetryAfter}' if the gateway
%% cannot be read: the seconds a refusing gateway asked for, else `undefined'.
%% Every node asks, whatever its `mode': a node in the default `debug' mode
%% used to stamp every assignment with block 0.
arweave_timestamp() ->
    URL = binary_to_list(<<(hb_opts:get(gateway))/binary, "/block/current">>),
    try hb_http_gate:httpc_request(get, {URL, []}, [{timeout, 5000}],
            [{body_format, binary}], #{}) of
        {ok, {{_, 200, _}, _, Body}} ->
            Fields = hb_json:decode(Body),
            {ok,
                {
                    hb_maps:get(<<"timestamp">>, Fields),
                    hb_maps:get(<<"height">>, Fields),
                    hb_maps:get(<<"indep_hash">>, Fields)
                }
            };
        {ok, {{_, Status, _}, Headers, _}} ->
            RetryAfter =
                case catch list_to_integer(
                        proplists:get_value("retry-after", Headers, "")) of
                    Secs when is_integer(Secs), Secs >= 0 -> Secs;
                    _ -> undefined
                end,
            ?event(warning,
                {arweave_timestamp_unavailable,
                    {status, Status},
                    {reason, proplists:get_value("reason", Headers)},
                    {retry_after, RetryAfter}
                }
            ),
            {error, RetryAfter};
        Other ->
            ?event(warning, {arweave_timestamp_unavailable, Other}),
            {error, undefined}
    catch Class:Reason ->
        ?event(warning, {arweave_timestamp_unavailable, {Class, Reason}}),
        {error, undefined}
    end.

%%% Bundling and data access API

%% @doc Upload a data item to the bundler node.
%% Note: Uploads once per commitment device. Callers should filter the 
%% commitments to only include the ones they are interested in, if this is not
%% the desired behavior.
upload(Msg, Opts) ->
    UploadResults = 
        lists:map(
            fun(Device) ->
                upload(Msg, Opts, Device)
            end,
            hb_message:commitment_devices(Msg, Opts)
        ),
    {ok, UploadResults}.
upload(Msg, Opts, <<"httpsig@1.0">>) ->
    case hb_opts:get(bundler_httpsig, not_found, Opts) of
        not_found ->
            {error, no_httpsig_bundler};
        Bundler ->
            ?event({uploading_item, Msg}),
            hb_http:post(Bundler, <<"/tx">>, Msg, Opts)
    end;
upload(Msg, Opts, _CommitmentDevice) ->
    ?event({uploading_item, Msg}),
    hb_ao:raw(
        <<"arweave@2.9">>,
        <<"tx">>,
        Msg,
        #{ <<"method">> => <<"POST">>, <<"arweave-subject">> => <<"base">> },
        Opts
    ).

%%% Tests

%% A bundler node, and its signer funded there: every signer pays the
%% bundler for its own bytes.
upload_test_opts() ->
    Wallet = hb:wallet(),
    Bundler = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => hb_test_utils:test_store() },
    Node = hb_http_server:start_node(Bundler),
    {ok, Ledger} = hb_device_load:reference(<<"bundler@1.0">>, #{}),
    ok = Ledger:credit(hb_util:human_id(crypto:strong_rand_bytes(32)),
        hb_util:human_id(ar_wallet:to_address(Wallet)), 1_000_000_000_000, Bundler),
    #{
        <<"bundler-ans104">> => Node,
        <<"priv-wallet">> => Wallet
    }.

upload_empty_message_test() ->
    Opts = upload_test_opts(),
    Msg = #{ <<"data">> => <<"TEST">> },
    Committed =
        hb_message:commit(
            Msg,
            Opts,
            <<"ans104@1.0">>
        ),
    Result = upload(Committed, Opts, <<"ans104@1.0">>),
    ?event({upload_result, Result}),
    ?assertMatch({ok, _}, Result).

upload_single_layer_message_test() ->
    Opts = upload_test_opts(),
    Msg = #{
        <<"data">> => <<"TEST">>,
        <<"basic">> => <<"value">>,
        <<"integer">> => 1,
        <<"target">> => hb_util:human_id(<<0:256>>)
    },
    Committed =
        hb_message:commit(
            Msg,
            Opts,
            <<"ans104@1.0">>
        ),
    Result = upload(Committed, Opts, <<"ans104@1.0">>),
    ?event({upload_result, Result}),
    ?assertMatch({ok, _}, Result).
