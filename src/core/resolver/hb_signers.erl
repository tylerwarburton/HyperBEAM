%%% @doc The keys that have signed a message this node scheduled: each one is
%%% proven not to be a process.
%%%
%%% A wallet's address is the hash of its public key; a process's ID is the
%%% ID of a signed data item. When a real signature commitment verifies, its
%%% `committer' is bound to the key that made it (`dev_ans104' checks the
%%% item's identity, `dev_httpsig' the committer its `keyid' gives), so that
%%% committer is a key holder, and a key holder's address is no process's ID
%%% short of a SHA-256 collision. A delivery whose target is one of them owes
%%% a wallet a notice and needs no lookup (`lib_process_delivery:read_target/2'),
%%% and a trusted peer is told so (`push@1.0/missing').
%%%
%%% The rules are `signer()''s: the algorithm is read from `type' or `alg',
%%% and only a real signature counts -- never an hmac (its committer is
%%% whatever it claims), never an unsigned commitment, never a tag. The
%%% committer must decode to an address (`hb_committer:address/1'); a label
%%% of a message ID does not. Only a message the scheduler verified is given
%%% here (`dev_scheduler').
%%%
%%% Kept in a node-wide table and, once per key, in the node's first local
%%% store (`signers/<address>'), so a restart forgets none of them.
-module(hb_signers).
-export([note/2, known/2, signature_commitment/1]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(TABLE, hb_signers).
%% The algorithms whose committer holds a key with an Arweave address.
-define(SIGNATURES, [<<"rsa-pss-sha256">>, <<"rsa-pss-sha512">>,
    <<"ed25519-sha512">>, <<"ecdsa-secp256k1-sha256">>]).

%% @doc Remember the address of every real signature commitment of `Msg', a
%% message this node verified.
note(#{ <<"commitments">> := Commitments }, Opts) when is_map(Commitments) ->
    lists:foreach(
        fun(C) ->
            case signature_commitment(C) of
                {ok, Address} -> remember(Address, Opts);
                error -> ok
            end
        end,
        maps:values(Commitments)
    );
note(_, _) -> ok.

%% @doc The address a commitment's key holds, when it is a real signature.
signature_commitment(C) when is_map(C) ->
    Alg = case maps:get(<<"type">>, C, undefined) of
        undefined -> maps:get(<<"alg">>, C, undefined);
        Type -> Type
    end,
    case lists:member(Alg, ?SIGNATURES) andalso maps:get(<<"committer">>, C, undefined) of
        Committer when is_binary(Committer) -> hb_committer:address(Committer);
        _ -> error
    end;
signature_commitment(_) -> error.

%% @doc Whether `ID' is a key that has signed a message this node scheduled.
known(ID, Opts) when ?IS_ID(ID) ->
    try ets:member(?TABLE, ID) of
        true -> true;
        false -> durably_known(ID, Opts)
    catch error:badarg -> durably_known(ID, Opts)
    end;
known(_, _) -> false.

durably_known(ID, Opts) ->
    case local_stores(Opts) of
        [] -> false;
        Stores ->
            case catch hb_store:read(Stores, #{ <<"read">> => key(ID) }, Opts) of
                {ok, _} ->
                    ensure_table(),
                    ets:insert(?TABLE, {ID}),
                    true;
                _ -> false
            end
    end.

remember(Address, Opts) ->
    ensure_table(),
    case ets:insert_new(?TABLE, {Address}) of
        false -> ok;
        true ->
            case local_stores(Opts) of
                [] -> ok;
                Stores -> catch hb_store:write(Stores, #{ key(Address) => <<"1">> }, Opts), ok
            end
    end.

key(Address) -> <<"signers/", Address/binary>>.

local_stores(Opts) ->
    case hb_store:scope(Opts, local) of
        #{ <<"store">> := Stores } when is_list(Stores) -> Stores;
        #{ <<"store">> := Store } when is_map(Store) -> [Store];
        _ -> []
    end.

%% The table is owned by a process that never exits: a table dies with its
%% owner, and the first caller is usually a short-lived request.
ensure_table() ->
    case ets:whereis(?TABLE) of
        undefined ->
            Parent = self(),
            Ref = make_ref(),
            Owner =
                spawn(fun() ->
                    try ets:new(?TABLE, [named_table, public, set, {read_concurrency, true}])
                    catch error:badarg -> ok
                    end,
                    Parent ! {Ref, ready},
                    receive stop -> ok end
                end),
            receive {Ref, ready} -> ok after 5000 -> ok end,
            _ = Owner,
            ok;
        _ -> ok
    end.

%%% Tests

addr(W) -> hb_util:human_id(ar_wallet:to_address(W)).

%% A signed message's key is known; its message ID is not.
signed_message_key_is_known_test() ->
    Store = hb_test_utils:test_store(hb_store_lmdb),
    ok = hb_store:start([Store], #{}, #{}),
    Opts = #{ <<"store">> => [Store] },
    W = ar_wallet:new(),
    Msg = hb_message:commit(#{ <<"action">> => <<"Transfer">> }, #{ <<"priv-wallet">> => W }),
    ok = note(Msg, Opts),
    ?assert(known(addr(W), Opts)),
    ?assertNot(known(hb_message:id(Msg, all, Opts), Opts)),
    % Durably: the table forgotten, the store still has it.
    ets:delete(?TABLE, addr(W)),
    ?assert(known(addr(W), Opts)).

%% An hmac commitment names whoever it claims: never a signer, nor an
%% unsigned one, nor a tag.
hmac_committer_is_never_known_test() ->
    Opts = #{ <<"store">> => [hb_test_utils:test_store(hb_store_lmdb)] },
    Victim = addr(ar_wallet:new()),
    Forged = #{
        <<"commitments">> => #{
            <<"x">> => #{ <<"type">> => <<"hmac-sha256">>, <<"committer">> => Victim },
            <<"y">> => #{ <<"alg">> => <<"hmac-sha256">>, <<"committer">> => Victim },
            <<"z">> => #{ <<"type">> => <<"unsigned-sha256">>, <<"committer">> => Victim }
        },
        <<"committer">> => Victim,
        <<"from">> => Victim
    },
    ok = note(Forged, Opts),
    ?assertNot(known(Victim, Opts)),
    % The harness's spelling: `alg' alone, a real signature.
    ok = note(#{ <<"commitments">> => #{ <<"w">> =>
        #{ <<"alg">> => <<"rsa-pss-sha512">>, <<"committer">> => Victim } } }, Opts),
    ?assert(known(Victim, Opts)).
