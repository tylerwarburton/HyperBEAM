%%% @doc What a node reads from a chain about one token before it endorses
%%% listing it, and how much of it a bridge vault holds. A helper of
%%% `bridge-attestor@1.0' (paralith-mono docs/plans/BRIDGE_MULTI_ASSET.md,
%%% section 3).
%%%
%%% `check/4' is the mechanical half of a listing: the decimals a proposal
%%% states must be the chain's own (the one listing error that mints at the
%%% wrong scale by a power of ten), a Solana mint carries none of the
%%% extensions that let its issuer take, tax or hide a transfer, and neither a
%%% Solana freeze authority nor a Sui regulated coin is listed unless the
%%% proposal accepts it (`accept'). Whether a token is safe to list stays the
%%% operators' decision.
%%%
%%%   evm     ERC-20 `decimals()' and `balanceOf(bridge)', `eth_call' at latest
%%%   solana  the mint's `getAccountInfo' (jsonParsed), the vault PDA
%%%           (`["vault", mint]' under the program) by `getTokenAccountBalance'
%%%   sui     GraphQL `coinMetadata' (decimals, regulatedState), the vault the
%%%           bridge object's `vaults' Bag holds under the coin's TypeName
-module(dev_bridge_attestor_listing).
-export([check/4, vault/4]).
-export([solana_pda/2, on_curve/1]).
-include_lib("eunit/include/eunit.hrl").

-define(TOKEN_PROGRAMS, [<<"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA">>,
    <<"TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb">>]).
%% Token-2022 extensions that let an issuer take, tax, hook, hide, pause or
%% pin a transfer: a vault holding such a mint is not ours alone, and a
%% paused or non-transferable mint could never be released.
-define(REFUSED_EXTENSIONS, [<<"transferFeeConfig">>, <<"transferHook">>,
    <<"permanentDelegate">>, <<"confidentialTransferMint">>, <<"pausableConfig">>,
    <<"nonTransferable">>]).
-define(SUI_GRAPHQL, <<"https://graphql.mainnet.sui.io/graphql">>).

%% @doc `ok', `{refused, Why}' (a verdict: the chain says no), or
%% `{error, Reason}' (the chain could not be read: no verdict, ask again).
%% `Admin' is the proposal's `admin' record: chain, token, decimals, and the
%% optional `accept' (`freeze-authority', `regulated').
check(Kind, C, Admin, Opts) ->
    Token = maps:get(<<"token">>, Admin),
    Stated = hb_util:int(maps:get(<<"decimals">>, Admin)),
    Accept = accepts(maps:get(<<"accept">>, Admin, [])),
    try read(Kind, C, Token, Opts) of
        {ok, Facts} -> verdict(Stated, Accept, Facts);
        {error, _} = Error -> Error
    catch _:Reason -> {error, Reason}
    end.

accepts(List) when is_list(List) -> List;
accepts(<<>>) -> [];
accepts(Text) when is_binary(Text) -> [string:trim(T) || T <- binary:split(Text, <<",">>, [global])];
accepts(_) -> [].

verdict(Stated, Accept, Facts = #{ decimals := Decimals }) ->
    Refusals =
        [<<"the chain says ", (integer_to_binary(Decimals))/binary, " decimals, the proposal ",
            (integer_to_binary(Stated))/binary>> || Decimals =/= Stated] ++
        [<<"mint is not an SPL token">> || maps:get(spl, Facts, true) =:= false] ++
        [<<"mint has the ", E/binary, " extension">> || E <- maps:get(extensions, Facts, [])] ++
        [<<"mint's new accounts start frozen">> || maps:get(frozen_default, Facts, false)] ++
        [<<"mint has a freeze authority the proposal does not accept">>
            || maps:get(freeze_authority, Facts, false),
               not lists:member(<<"freeze-authority">>, Accept)] ++
        [<<"coin is regulated and the proposal does not accept it">>
            || maps:get(regulated, Facts, false), not lists:member(<<"regulated">>, Accept)],
    case Refusals of
        [] -> ok;
        [Why | _] -> {refused, Why}
    end.

read(<<"evm">>, C, Token, Opts) ->
    case eth_call(C, Token, <<"0x313ce567">>, Opts) of
        {ok, Word} -> {ok, #{ decimals => Word }};
        Error -> Error
    end;
read(<<"solana">>, C, Mint, Opts) ->
    Params = [Mint, #{ <<"encoding">> => <<"jsonParsed">>,
        <<"commitment">> => maps:get(<<"commitment">>, C, <<"confirmed">>) }],
    case dev_bridge_attestor_chains:rpc(maps:get(<<"rpc">>, C), <<"getAccountInfo">>, Params, Opts) of
        {ok, #{ <<"value">> := null }} -> {error, mint_not_found};
        {ok, #{ <<"value">> := #{ <<"owner">> := Owner, <<"data">> := Data } }} ->
            solana_facts(lists:member(Owner, ?TOKEN_PROGRAMS), Data);
        {ok, Other} -> {error, {solana_mint, Other}};
        Error -> Error
    end;
read(<<"sui">>, C, CoinType, Opts) ->
    Query = <<"query($t: String!) { coinMetadata(coinType: $t) { decimals regulatedState } }">>,
    case graphql(C, Query, #{ <<"t">> => CoinType }, Opts) of
        {ok, #{ <<"coinMetadata">> := #{ <<"decimals">> := D } = M }} when is_integer(D) ->
            {ok, #{ decimals => D, regulated => maps:get(<<"regulatedState">>, M, null) =/= <<"UNREGULATED">> }};
        {ok, #{ <<"coinMetadata">> := null }} -> {error, coin_metadata_not_found};
        {ok, Other} -> {error, {sui_coin_metadata, Other}};
        Error -> Error
    end.

solana_facts(true, #{ <<"parsed">> := #{ <<"type">> := <<"mint">>, <<"info">> := Info } }) ->
    Extensions = [E || X <- maps:get(<<"extensions">>, Info, []), is_map(X),
        E <- [maps:get(<<"extension">>, X, <<>>)]],
    Frozen = [X || X <- maps:get(<<"extensions">>, Info, []), is_map(X),
        maps:get(<<"extension">>, X, <<>>) =:= <<"defaultAccountState">>,
        maps:get(<<"accountState">>, maps:get(<<"state">>, X, #{}), <<>>) =:= <<"frozen">>],
    {ok, #{ decimals => maps:get(<<"decimals">>, Info), spl => true,
        extensions => [E || E <- Extensions, lists:member(E, ?REFUSED_EXTENSIONS)],
        frozen_default => Frozen =/= [],
        freeze_authority => maps:get(<<"freezeAuthority">>, Info, null) =/= null }};
solana_facts(_, _) ->
    {ok, #{ decimals => -1, spl => false }}.

%% @doc How much of `Token' the family's vault on this chain holds, in the
%% token's own units.
vault(<<"evm">>, C, Token, Opts) ->
    <<"0x", Bridge:40/binary>> = hb_util:to_lower(maps:get(<<"contract">>, C)),
    eth_call(C, Token, <<"0x70a08231", (binary:copy(<<"0">>, 24))/binary, Bridge/binary>>, Opts);
vault(<<"solana">>, C, Mint, Opts) ->
    Program = dev_bridge_attestor_sign:base58_decode(maps:get(<<"program">>, C)),
    Vault = solana_pda([<<"vault">>, dev_bridge_attestor_sign:base58_decode(Mint)], Program),
    Params = [dev_bridge_attestor_sign:base58_encode(Vault),
        #{ <<"commitment">> => maps:get(<<"commitment">>, C, <<"confirmed">>) }],
    case dev_bridge_attestor_chains:rpc(maps:get(<<"rpc">>, C), <<"getTokenAccountBalance">>, Params, Opts) of
        {ok, #{ <<"value">> := #{ <<"amount">> := Amount } }} -> {ok, binary_to_integer(Amount)};
        {ok, Other} -> {error, {solana_vault, Other}};
        Error -> Error
    end;
vault(<<"sui">>, C, CoinType, Opts) ->
    Bag = <<"query($b: SuiAddress!) { object(address: $b) { asMoveObject { contents { json } } } }">>,
    Field = <<"query($v: SuiAddress!, $n: Base64!) { address(address: $v) { dynamicField(",
        "name: { type: \"0x1::type_name::TypeName\", bcs: $n }) { value { ... on MoveValue { json } } } } }">>,
    maybe
        {ok, #{ <<"object">> := #{ <<"asMoveObject">> := #{ <<"contents">> := #{ <<"json">> :=
            #{ <<"vaults">> := #{ <<"id">> := Vaults } } } } } }} ?=
                graphql(C, Bag, #{ <<"b">> => maps:get(<<"bridge">>, C) }, Opts),
        {ok, #{ <<"address">> := #{ <<"dynamicField">> := Found } }} ?=
            graphql(C, Field, #{ <<"v">> => Vaults, <<"n">> => type_name_bcs(CoinType) }, Opts),
        case Found of
            null -> {ok, 0};
            #{ <<"value">> := #{ <<"json">> := Value } } -> {ok, hb_util:int(Value)}
        end
    else
        {error, _} = Error -> Error;
        Other -> {error, {sui_vault, Other}}
    end.

%% The Bag key a Sui vault sits under: `type_name::with_original_ids<T>()',
%% the coin type without its `0x', as BCS (a ULEB128 length, then the bytes).
type_name_bcs(<<"0x", Type/binary>>) -> type_name_bcs(Type);
type_name_bcs(Type) -> base64:encode(<<(uleb128(byte_size(Type)))/binary, Type/binary>>).

uleb128(N) when N < 128 -> <<N>>;
uleb128(N) -> <<(128 bor (N band 127)), (uleb128(N bsr 7))/binary>>.

eth_call(C, To, Data, Opts) ->
    Call = #{ <<"to">> => To, <<"data">> => Data },
    case dev_bridge_attestor_chains:rpc(maps:get(<<"rpc">>, C), <<"eth_call">>, [Call, <<"latest">>], Opts) of
        {ok, <<"0x", Hex/binary>>} when byte_size(Hex) >= 64 ->
            {ok, binary_to_integer(binary:part(Hex, 0, 64), 16)};
        {ok, Other} -> {error, {eth_call, Other}};
        Error -> Error
    end.

graphql(C, Query, Vars, Opts) ->
    Url = maps:get(<<"graphql">>, C, ?SUI_GRAPHQL),
    case dev_bridge_attestor_chains:post_json(Url, #{ <<"query">> => Query, <<"variables">> => Vars }, Opts) of
        {ok, #{ <<"data">> := Data }} when is_map(Data) -> {ok, Data};
        {ok, Other} -> {error, {sui_graphql, Other}};
        Error -> Error
    end.

%%% Solana program addresses ----------------------------------------------------

%% @doc `find_program_address': the first bump, from 255 down, whose hash is
%% off the ed25519 curve.
solana_pda(Seeds, Program) -> solana_pda(Seeds, Program, 255).

solana_pda(Seeds, Program, Bump) when Bump >= 0 ->
    Hash = crypto:hash(sha256, [Seeds, <<Bump>>, Program, <<"ProgramDerivedAddress">>]),
    case on_curve(Hash) of
        false -> Hash;
        true -> solana_pda(Seeds, Program, Bump - 1)
    end.

%% @doc Does these 32 bytes decompress to an ed25519 point? `y' (the low 255
%% bits) gives x^2 = (y^2 - 1) / (d y^2 + 1), which is a point iff it is a
%% square mod p.
on_curve(<<Bytes:32/binary>>) ->
    P = (1 bsl 255) - 19,
    <<Y0:256/little>> = Bytes,
    Y = (Y0 band ((1 bsl 255) - 1)) rem P,
    D = (-121665 * inv(121666, P)) rem P + P,
    Y2 = Y * Y rem P,
    U = (Y2 - 1 + P) rem P,
    V = (D * Y2 + 1) rem P,
    X2 = U * inv(V, P) rem P,
    X2 =:= 0 orelse binary:decode_unsigned(crypto:mod_pow(X2, (P - 1) div 2, P)) =:= 1.

inv(A, P) -> binary:decode_unsigned(crypto:mod_pow(A, P - 2, P)).

%%% Tests ---------------------------------------------------------------------

%% `@solana/web3.js' PublicKey.findProgramAddressSync, and isOnCurve.
solana_pda_test() ->
    Program = dev_bridge_attestor_sign:base58_decode(<<"CHymwbMHQafY1eARurPciZWCEQSNFKMnZYQWLAzKBywX">>),
    ?assert(on_curve(dev_bridge_attestor_sign:base58_decode(
        <<"9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin">>))),
    B58 = fun dev_bridge_attestor_sign:base58_encode/1,
    % Bump 253: the hashes at 255 and 254 are on the curve.
    ?assertEqual(<<"4ezwbEgvztirZ6RwVGthvhNFL7EM9Tazk3dGiPxPsHUC">>,
        B58(solana_pda([<<"config">>], Program))),
    Mint = dev_bridge_attestor_sign:base58_decode(<<"9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin">>),
    ?assertEqual(<<"3iiZKxkGZs1kg7Yf2Majr2P4h3AJj4MEsube1eKxWuJj">>,
        B58(solana_pda([<<"vault">>, Mint], Program))).

decimals_verdict_test() ->
    ?assertEqual(ok, verdict(6, [], #{ decimals => 6 })),
    ?assertMatch({refused, <<"the chain says 18 decimals, the proposal 6">>},
        verdict(6, [], #{ decimals => 18 })).

solana_verdict_test() ->
    Mint = fun(Info) -> {ok, F} = solana_facts(true, #{ <<"parsed">> =>
        #{ <<"type">> => <<"mint">>, <<"info">> => Info#{ <<"decimals">> => 6 } } }), F end,
    ?assertEqual(ok, verdict(6, [], Mint(#{ <<"freezeAuthority">> => null }))),
    Usdc = Mint(#{ <<"freezeAuthority">> => <<"7dGbd2QZcCKcTndnHcTL8q7SMVXAkp688NTQYwrRCrar">> }),
    ?assertMatch({refused, _}, verdict(6, [], Usdc)),
    ?assertEqual(ok, verdict(6, accepts(<<"freeze-authority">>), Usdc)),
    Fee = Mint(#{ <<"freezeAuthority">> => null, <<"extensions">> =>
        [#{ <<"extension">> => <<"transferFeeConfig">> }, #{ <<"extension">> => <<"metadataPointer">> }] }),
    ?assertEqual({refused, <<"mint has the transferFeeConfig extension">>}, verdict(6, [], Fee)),
    % Every refused extension, one at a time; a display-only one passes.
    [?assertEqual({refused, <<"mint has the ", E/binary, " extension">>},
        verdict(6, [], Mint(#{ <<"freezeAuthority">> => null, <<"extensions">> => [#{ <<"extension">> => E }] })))
        || E <- ?REFUSED_EXTENSIONS],
    [?assertEqual(ok, verdict(6, [], Mint(#{ <<"freezeAuthority">> => null,
        <<"extensions">> => [#{ <<"extension">> => E }] })))
        || E <- [<<"metadataPointer">>, <<"tokenMetadata">>, <<"interestBearingConfig">>, <<"mintCloseAuthority">>]],
    % `accept' never waives an extension: only a freeze authority or regulation.
    ?assertMatch({refused, _}, verdict(6, accepts(<<"freeze-authority,regulated">>),
        Mint(#{ <<"freezeAuthority">> => null, <<"extensions">> => [#{ <<"extension">> => <<"pausableConfig">> }] }))),
    Frozen = Mint(#{ <<"freezeAuthority">> => null, <<"extensions">> =>
        [#{ <<"extension">> => <<"defaultAccountState">>, <<"state">> => #{ <<"accountState">> => <<"frozen">> } }] }),
    ?assertEqual({refused, <<"mint's new accounts start frozen">>}, verdict(6, [], Frozen)),
    {ok, NotSpl} = solana_facts(false, #{}),
    ?assertMatch({refused, _}, verdict(6, [], NotSpl)).

sui_verdict_test() ->
    ?assertMatch({refused, _}, verdict(6, [], #{ decimals => 6, regulated => true })),
    ?assertEqual(ok, verdict(6, [<<"regulated">>], #{ decimals => 6, regulated => true })).

%% The Bag key of the live TEST-USDC vault (read from Sui mainnet, 2026-11-28).
type_name_bcs_test() ->
    Type = <<"a77c343a016f684691200e5cb0716b125a25e32e904949171353b5ccb990975c::test_usdc::TEST_USDC">>,
    ?assertEqual(type_name_bcs(Type), type_name_bcs(<<"0x", Type/binary>>)),
    ?assertEqual(<<(byte_size(Type)), Type/binary>>, base64:decode(type_name_bcs(Type))),
    ?assertEqual(<<16#ac, 16#02>>, uleb128(300)).

%% The live mainnet bridge's TEST-USDC on each chain, read through the
%% node's own HTTP client: only when `BRIDGE_LIVE_BASE_RPC' and
%% `BRIDGE_LIVE_SOLANA_RPC' name RPCs (they carry provider keys, so they are
%% never in the source). Sui is read from its public GraphQL.
live_reads_test_() ->
    case {os:getenv("BRIDGE_LIVE_BASE_RPC"), os:getenv("BRIDGE_LIVE_SOLANA_RPC")} of
        {Base, Solana} when is_list(Base), is_list(Solana) ->
            {timeout, 120, fun() -> live_reads(list_to_binary(Base), list_to_binary(Solana)) end};
        _ -> []
    end.

live_reads(BaseRpc, SolanaRpc) ->
    hb:init(),
    Opts = #{},
    Chains = [
        {<<"evm">>, #{ <<"rpc">> => BaseRpc, <<"contract">> => <<"0x00394954ee2b1eda0467ad0199c7a6f686cb2a36">> },
            <<"0xe498e532e96fa34cf3c094357fd3e64e6dc4d4a6">>},
        {<<"solana">>, #{ <<"rpc">> => SolanaRpc, <<"program">> => <<"CHymwbMHQafY1eARurPciZWCEQSNFKMnZYQWLAzKBywX">>,
            <<"commitment">> => <<"finalized">> }, <<"AiVx6ab4xFLAiFcHYK9UFHcHo88GjZ2DNjSUtR9Y8cft">>},
        {<<"sui">>, #{ <<"bridge">> => <<"0xc20965a424a94972d74f72448d7203489ff6c1f468733239682b8713ef4b4a35">> },
            <<"0xa77c343a016f684691200e5cb0716b125a25e32e904949171353b5ccb990975c::test_usdc::TEST_USDC">>}],
    lists:foreach(fun({Kind, C, Token}) ->
        Admin = #{ <<"token">> => Token, <<"decimals">> => 6 },
        Verdict = check(Kind, C, Admin, Opts),
        Wrong = check(Kind, C, Admin#{ <<"decimals">> => 18 }, Opts),
        Vault = vault(Kind, C, Token, Opts),
        io:format(standard_error, "live ~s: ~p / wrong decimals: ~p / vault: ~p~n", [Kind, Verdict, Wrong, Vault]),
        ?assertMatch({refused, <<"the chain says 6 decimals", _/binary>>}, Wrong),
        ?assertMatch({ok, N} when is_integer(N) andalso N > 0, Vault)
    end, Chains),
    % TEST-USDC carries no freeze authority and is not regulated.
    [?assertEqual(ok, check(K, C, #{ <<"token">> => T, <<"decimals">> => 6 }, Opts)) || {K, C, T} <- Chains],
    % Real USDC is regulated on Sui: refused unless the proposal accepts it.
    Usdc = <<"0xdba34672e30cb065b1f93e3ab55318768fd6fef66c15942c9f7cb846e2f900e7::usdc::USDC">>,
    ?assertMatch({refused, <<"coin is regulated", _/binary>>}, check(<<"sui">>, #{}, #{ <<"token">> => Usdc, <<"decimals">> => 6 }, Opts)),
    ?assertEqual(ok, check(<<"sui">>, #{}, #{ <<"token">> => Usdc, <<"decimals">> => 6, <<"accept">> => <<"regulated">> }, Opts)).
