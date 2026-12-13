%%% @doc The scheduler's door for messages that claim a process origin.
%%%
%%% A contract believes a `from-process' only when its OWN scheduler admitted
%%% it: the scheduler writes the admission into the assignment it signs (the
%%% `admit-*' keys), never into the message, whose bytes and ID stay as sent.
%%%
%%% S is a signer of the message (`hb_message:signers/2', after every
%%% commitment verified), never a stamp: the deliverer signs a push with the
%%% keys the target names (`lib_process_delivery:apply_security/4'), so a
%%% signer is the only origin a door can check. Whose word counts is node
%%% policy (`scheduler-admission', rendered from paralith-purge
%%% infra/nodes/trust.json):
%%%
%%%   - S is a key this node holds (`hb_opts:as/2', the deliverer's own
%%%     test): `local'.
%%%   - S is `trusted': no recompute.
%%%   - S is `verified': S's signature counts for nothing. The entry must be
%%%     one this node recomputed from S's verified, Arweave-confirmed schedule
%%%     (`dev_scheduler_follower'), byte for byte.
%%%
%%% Whatever the policy, S must be the scheduler the sender's own definition
%%% names (its ID is the sender's, so its bytes vouch for themselves): a
%%% scheduler speaks only for the processes it schedules.
%%%
%%% A message no signer of which has a policy is scheduled as sent, with no
%%% admission: a contract reads a `from-process' only off `admit-*', so a
%%% wallet's own stamps are inert and reach it unchanged.
%%%
%%% Every admitted message must be for the process it is scheduled on, and an
%%% outbox entry (`from-process', `from-slot', `from-outbox-key') is assigned
%%% at most once per process however often it is signed again: its admission
%%% ID joins the message's signature IDs in the scheduler's dedup index.
%%%
%%% A sender no policy signer schedules admits nothing either. A policy
%%% signer's stamps that can never be admitted (a stamp missing, spelled
%%% twice or unreadable, another process's message, a sender unknown here)
%%% are refused with 400 at the door, never scheduled unadmitted: that was an
%%% assignment the deliverer finished and the contract ignored. The door also
%%% refuses with 403, when a commitment does not verify or a verified entry
%%% mismatches or forked, and 503, while a verified entry or a peer sender's
%%% definition is not available yet, with the follower's `retry-after' when
%%% it has one; a remote deliverer retries all three.
-module(dev_scheduler_admission).
-export([admit/3, check/3, ids/2, keys/2, peer/2, policy/2, location/2]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%% The stamps the deliverer writes (`lib_process_delivery:augment_message/3'),
%% by normalised name, and the admission key each becomes.
-define(STAMPS, [
    {<<"fromprocess">>, <<"admit-process">>},
    {<<"fromslot">>, <<"admit-slot">>},
    {<<"fromoutboxkey">>, <<"admit-outbox-key">>},
    {<<"fromentry">>, <<"admit-entry">>}
]).
-define(PRIV_KEY, <<"scheduler-admission">>).

%% @doc `{ok, Req}' to schedule (with the admission in its private keys when
%% it claims a process origin), or `{error, Response}'.
admit(ProcID, Req, Opts) ->
    try
        case check(ProcID, Req, Opts, door) of
            none -> {ok, Req};
            {Stamps, Policy, Epoch} ->
                Admission =
                    Stamps#{
                        <<"admit-policy">> => hb_util:bin(Policy),
                        <<"admit-policy-epoch">> => Epoch
                    },
                {ok, hb_private:set(Req, ?PRIV_KEY, Admission, Opts)}
        end
    catch
        throw:{refused, Status, Why} -> refused(ProcID, Status, Why, #{});
        throw:{refused, Status, Why, Extra} -> refused(ProcID, Status, Why, Extra)
    end.

%% @doc The door's whole judgement of `Req' as an input of `ProcID', without
%% scheduling anything: `none' for a message that claims no process origin,
%% `{Stamps, Policy, Epoch}' for one this node admits, and a thrown
%% `{refused, Status, Why}' otherwise. The follower runs the same function on
%% every input of a schedule it recomputes (`dev_scheduler_follower').
check(ProcID, Req, Opts) -> check(ProcID, Req, Opts, judge).

%% `door' when the message is being scheduled here, `judge' when the follower
%% asks what the door would have made of an input of another node's schedule
%% (`admit_from/5').
check(ProcID, Req, Opts, Mode) ->
    case has_stamp(Req, Opts) of
        false -> none;
        true ->
            % Whatever the node's `verify_assignments' says: the policy below
            % reads the signers.
            need((catch hb_message:verify(Req, all, Opts)) =:= true, 403,
                <<"a commitment does not verify">>),
            case [ {S, P} || S <- signers(Req, Opts), {P, _} <- [policy(S, Opts)], P =/= none ] of
                [] when Mode =:= judge ->
                    % An input of a schedule we verify, delivered by a
                    % scheduler outside our graph: verified the way any
                    % untrusted scheduler is, by re-executing its schedule
                    % (reached through its location record), never believed
                    % and never `none' -- the sender's scheduler admitted it,
                    % so `none' stopped the follower for good. It waits while
                    % the stranger cannot be located (fail closed).
                    case signers(Req, Opts) of
                        [] -> none;
                        Strangers -> admit_from(ProcID, Req, [{S, verified} || S <- Strangers], Opts, Mode)
                    end;
                [] -> none;
                Candidates -> admit_from(ProcID, Req, Candidates, Opts, Mode)
            end
    end.

%% The stamps of a message a policy signer signed, admitted under a candidate
%% the sender's definition names as its scheduler. A sender no candidate
%% schedules admits nothing: the message is scheduled as sent.
%%
%% Stamps that can never be admitted (missing, spelled twice, unreadable, for
%% another process) are refused 400 at the door. They used to admit nothing
%% too, and that lost the entry: the message was assigned, the deliverer was
%% answered 200 with a slot and finished it, and the contract, which believes
%% a `from-process' only off `admit-*', ignored it. A refusal is retried by a
%% remote deliverer and finishes a local one as a counted terminal. As an
%% input of another node's schedule (`judge') such a message was put there
%% by that node and admits nothing, as before: the follower must not stop on
%% a message anyone could have replayed into a schedule.
admit_from(ProcID, Req, Candidates, Opts, Mode) ->
    try
        Stamps = #{ <<"admit-process">> := Sender } = stamps(Req, Opts),
        need(for_process(Req, ProcID, Opts), 400, <<"message is for another process">>),
        case [ C || C = {S, _} <- Candidates, schedules(S, Sender, Opts) ] of
            [{S, Policy} | _] ->
                case Policy of
                    verified -> ok = dev_scheduler_follower:check(S, Stamps, Req, ProcID, Opts);
                    _ -> ok
                end,
                {_, Epoch} = policy(S, Opts),
                {Stamps#{ <<"admit-scheduler">> => S }, Policy, Epoch};
            [] -> none
        end
    catch throw:{refused, 400, Why} when Mode =:= judge ->
        ?event(scheduling, {admits_nothing, {proc_id, ProcID}, {why, Why}}),
        none
    end.

%% @doc The admission the door attached to a request, as `admit-*' keys to
%% merge into its assignment; `#{}' for a message that claims no origin.
keys(Msg, Opts) ->
    case hb_private:get(?PRIV_KEY, Msg, not_found, Opts) of
        Admission when is_map(Admission) -> Admission;
        _ -> #{}
    end.

%% @doc The dedup ID of the outbox entry an admission names: `[]' or one ID.
%% Reads `admit-*' keys from any map that holds them, so the same function
%% indexes a request's admission and checks a stored assignment.
ids(Map, Opts) ->
    Get = fun(K) -> hb_maps:get(K, Map, not_found, Opts#{ <<"hashpath">> => ignore }) end,
    case {Get(<<"admit-process">>), Get(<<"admit-slot">>), Get(<<"admit-outbox-key">>)} of
        {P, Slot, Key} when is_binary(P), Slot =/= not_found, Key =/= not_found ->
            [hb_util:human_id(
                crypto:hash(sha256,
                    <<"admit\n", (hb_util:human_id(P))/binary, "\n",
                      (hb_util:bin(hb_util:int(Slot)))/binary, "\n",
                      (hb_util:bin(Key))/binary>>))];
        _ -> []
    end.

%% @doc `{local | trusted | verified | none, Epoch}' for scheduler `S'. A key
%% this node holds is `local', the same test the deliverer makes before it
%% signs for a process (`lib_process_delivery:is_scheduler/2').
policy(S, Opts) ->
    Cfg = hb_opts:get(<<"scheduler-admission">>, #{}, Opts),
    Epoch = hb_util:int(hb_maps:get(<<"epoch">>, Cfg, 0, Opts)),
    case element(1, hb_opts:as(S, Opts)) of
        ok -> {local, Epoch};
        _ ->
            case hb_maps:get(<<"policy">>, peer(S, Opts), none, Opts) of
                <<"trusted">> -> {trusted, Epoch};
                <<"verified">> -> {verified, Epoch};
                _ -> {none, Epoch}
            end
    end.

%% @doc Scheduler `S''s entry in the node's `scheduler-admission' peers, a
%% list of `#{ address, policy, location }', or `#{}'. A list, not a map keyed
%% by address: loading a node config lowercases map keys, and an address is
%% case-sensitive.
peer(S, Opts) ->
    Cfg = hb_opts:get(<<"scheduler-admission">>, #{}, Opts),
    URI = hb_committer:uri(S),
    Peers = hb_util:message_to_ordered_list(hb_maps:get(<<"peers">>, Cfg, [], Opts), Opts),
    case [ V || V = #{ <<"address">> := A } <- Peers, hb_committer:uri(A) =:= URI ] of
        [V] -> V;
        _ -> #{}
    end.

%% The message's signers as committer URIs: every commitment with a
%% committer (`hb_message:signers/2'), whatever its signature type; an hmac
%% names nobody. Read only after every commitment verified.
signers(Msg, Opts) ->
    lists:usort([ hb_committer:uri(C) || C <- hb_message:signers(Msg, Opts) ]).

%%% Internal ------------------------------------------------------------------

%% Does the message claim a process origin (any spelling of `from-process')?
has_stamp(Req, Opts) ->
    lists:any(fun(K) -> is_binary(K) andalso normal(K) =:= <<"fromprocess">> end,
        hb_maps:keys(Req, Opts)).

%% The `from-*' stamps, as `admit-*' keys; a refusal when one is spelled
%% twice or one the deliverer always writes is missing. Names are compared
%% lowercased with `-' and `_' removed, as the contracts compare them
%% (CLAUDE.md, tag separators).
stamps(Req, Opts) ->
    Keys = [ K || K <- hb_maps:keys(Req, Opts), is_binary(K) ],
    maps:from_list(
        [ case [ K || K <- Keys, normal(K) =:= Name ] of
              [K] -> {Admit, value(Admit, hb_maps:get(K, Req, undefined, Opts))};
              [] -> throw({refused, 400, <<"missing stamp ", Name/binary>>});
              _ -> throw({refused, 400, <<"ambiguous stamp ", Name/binary>>})
          end
        || {Name, Admit} <- ?STAMPS ]).

value(Admit, V) ->
    try value2(Admit, V)
    catch _:_ -> throw({refused, 400, <<"unreadable stamp ", Admit/binary>>})
    end.
value2(<<"admit-slot">>, V) -> hb_util:int(V);
value2(<<"admit-process">>, V) -> hb_util:human_id(V);
value2(_, V) when is_binary(V) -> V.

normal(K) ->
    << <<C>> || <<C>> <= string:lowercase(K), C =/= $-, C =/= $_ >>.

%% The message is for `ProcID': its `target' names it, or it is `ProcID''s
%% own definition. (`lib_bridge_replica:message_for_process/4'.)
for_process(Req, ProcID, Opts) ->
    case hb_maps:get(<<"target">>, Req, none, Opts) of
        none ->
            hb_maps:get(<<"type">>, Req, none, Opts) =:= <<"Process">>
                andalso (catch hb_message:id(Req, all, Opts)) =:= hb_util:human_id(ProcID);
        T -> (catch hb_util:human_id(T)) =:= hb_util:human_id(ProcID)
    end.

%% `S' is the one scheduler the sender's definition names, read as a
%% scheduler reads it to sign the sender's assignments
%% (`dev_scheduler_server:commitment_wallets/2'). The definition comes from
%% this node's stores, else from S's node once (then kept here); its ID is
%% `Sender', so where it came from does not matter.
schedules(S, Sender, Opts) ->
    Def = definition(Sender, S, Opts),
    Named = hb_ao:get_first(
        [{Def, <<"scheduler">>}, {Def, <<"scheduler-location">>}], [], Opts),
    lists:member(hb_committer:uri(S), [ hb_committer:uri(N)
        || N <- (catch dev_scheduler:parse_schedulers(Named)), is_binary(N) ]).

definition(Sender, S, Opts) ->
    Known = peer(S, Opts) =/= #{},
    SchedulerStore = hb_opts:get(scheduler_store, hb_opts:get(store, no_viable_store, Opts), Opts),
    Here = [ fun() -> hb_cache:read(Sender, O) end
           || O <- [Opts, Opts#{ <<"store">> => SchedulerStore }] ],
    case vouched(Here, Sender, Opts) of
        {ok, Def} -> Def;
        none ->
            Url =
                case location(S, Opts) of
                    undefined when Known -> throw({refused, 400, <<"the sender is unknown here">>});
                    undefined -> throw({refused, 503, <<"the input's scheduler cannot be located yet">>});
                    U -> U
                end,
            case vouched([ fun() -> hb_http:get(Url, <<"/", Sender/binary>>, Opts) end ],
                    Sender, Opts) of
                {ok, Def} ->
                    {ok, _} = hb_cache:write(Def, Opts),
                    Def;
                none -> throw({refused, 503, <<"the sender's definition is not available yet">>})
            end
    end.

%% @doc Where scheduler `S' is reached: its `scheduler-admission' peer entry's
%% `location', else the URL of its own signed location record
%% (`location@1.0', from this node's cache or a gateway); `undefined' when
%% neither is known. Transport only: nothing read from it is believed
%% unverified.
location(S, Opts) ->
    case hb_maps:get(<<"location">>, peer(S, Opts), undefined, Opts) of
        undefined -> record_location(hb_util:committer_address(S), Opts);
        U -> U
    end.

%% A stranger's location record, looked up at most once an hour when found
%% and once a minute when not: every push of a stranger's sender asks, and
%% a lookup can go to a gateway.
-define(LOCATIONS, dev_scheduler_admission_locations).
-define(LOCATION_FOUND_MS, 3600000).
-define(LOCATION_MISSING_MS, 60000).
record_location(Address, Opts) ->
    Now = erlang:monotonic_time(millisecond),
    ensure_locations(),
    case ets:lookup(?LOCATIONS, Address) of
        [{_, URL, Until}] when Until > Now -> URL;
        _ ->
            URL =
                try hb_ao:resolve(#{ <<"device">> => <<"location@1.0">> }, Address, Opts) of
                    {ok, Record} when is_map(Record) ->
                        case hb_maps:get(<<"url">>, Record, undefined, Opts) of
                            U when is_binary(U) -> U;
                            _ -> undefined
                        end;
                    _ -> undefined
                catch _:_ -> undefined
                end,
            TTL = case URL of undefined -> ?LOCATION_MISSING_MS; _ -> ?LOCATION_FOUND_MS end,
            ets:insert(?LOCATIONS, {Address, URL, Now + TTL}),
            URL
    end.

%% Owned by a process that never exits: a table dies with its owner.
ensure_locations() ->
    case ets:whereis(?LOCATIONS) of
        undefined ->
            Parent = self(),
            Ref = make_ref(),
            spawn(fun() ->
                try ets:new(?LOCATIONS, [named_table, public, set]) of
                    _ -> Parent ! {Ref, ok}, receive after infinity -> ok end
                catch error:badarg -> Parent ! {Ref, ok}
                end
            end),
            receive {Ref, ok} -> ok after 5000 -> ok end;
        _ -> ok
    end.

%% The first candidate that is `Sender''s definition: its ID is `Sender' and
%% every commitment on it verifies.
vouched([], _Sender, _Opts) -> none;
vouched([Get | Rest], Sender, Opts) ->
    Def =
        case catch Get() of
            {ok, Raw} -> catch hb_cache:ensure_all_loaded(Raw, Opts);
            _ -> none
        end,
    case is_map(Def)
            andalso (catch hb_message:id(Def, all, Opts)) =:= Sender
            andalso (catch hb_message:verify(Def, all, Opts)) =:= true of
        true -> {ok, Def};
        false -> vouched(Rest, Sender, Opts)
    end.

need(true, _, _) -> ok;
need(_, Status, Why) -> throw({refused, Status, Why}).

%% `Extra' rides on the response: the follower's `retry-after' (seconds) on a
%% 503 for an entry it has not verified yet.
refused(ProcID, Status, Why, Extra) ->
    ?event(scheduling, {admission_refused, {proc_id, ProcID}, {status, Status}, {why, Why}}),
    {error, Extra#{ <<"status">> => Status, <<"body">> => Why,
        <<"process">> => hb_util:human_id(ProcID) }}.

%%% Tests ---------------------------------------------------------------------

test_opts() ->
    Store = hb_test_utils:test_store(),
    ok = hb_store:start([Store]),
    #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => [Store] }.

addr(W) -> hb_util:human_id(ar_wallet:to_address(W)).

%% A sender process scheduled by `Scheduler', its definition in `Opts''s store.
sender(Scheduler, Opts) ->
    Def = hb_message:commit(
        #{ <<"type">> => <<"Process">>, <<"device">> => <<"process@1.0">>,
           <<"scheduler">> => Scheduler,
           <<"test-random-seed">> => rand:uniform(1 bsl 40) },
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>),
    {ok, _} = hb_cache:write(Def, Opts),
    hb_util:human_id(hb_message:id(Def, all, Opts)).

push(Wallet, Target, Overrides, Opts) ->
    hb_message:commit(
        maps:merge(
            #{
                <<"target">> => Target,
                <<"action">> => <<"Credit-Notice">>,
                <<"from-process">> => sender(addr(Wallet), Opts),
                <<"from-slot">> => 7,
                <<"from-outbox-key">> => <<"1">>,
                <<"from-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)),
                <<"from-scheduler">> => addr(Wallet)
            },
            Overrides),
        #{ <<"priv-wallet">> => Wallet }, <<"httpsig@1.0">>).

with_peer(Opts, W, Policy) ->
    Opts#{ <<"scheduler-admission">> => #{ <<"epoch">> => 3,
        <<"peers">> => [#{ <<"address">> => addr(W), <<"policy">> => Policy }] } }.

target() -> hb_util:human_id(crypto:strong_rand_bytes(32)).

%% Scheduled as sent, with no admission.
unadmitted(Msg, {ok, Out}, Opts) -> Out =:= Msg andalso keys(Out, Opts) =:= #{};
unadmitted(_, _, _) -> false.

status(Res) ->
    case Res of
        {error, #{ <<"status">> := S }} -> S;
        Other -> Other
    end.

ordinary_message_passes_untouched_test() ->
    Opts = test_opts(),
    Msg = hb_message:commit(#{ <<"target">> => <<"x">>, <<"action">> => <<"Ping">> },
        Opts, <<"httpsig@1.0">>),
    ?assertEqual({ok, Msg}, admit(<<"x">>, Msg, Opts)),
    ?assertEqual(#{}, keys(Msg, Opts)).

local_push_admitted_test() ->
    Opts = #{ <<"priv-wallet">> := W } = test_opts(),
    Target = target(),
    {ok, Admitted} = admit(Target, push(W, Target, #{}, Opts), Opts),
    Keys = keys(Admitted, Opts),
    ?assertEqual(<<"local">>, maps:get(<<"admit-policy">>, Keys)),
    ?assertEqual(7, maps:get(<<"admit-slot">>, Keys)),
    ?assertEqual(1, length(ids(Keys, Opts))).

%% The policy as a node loads it from its JSON config: an address is
%% case-sensitive, and the loader lowercases map keys, so peers are a list.
json_config_peer_is_found_test() ->
    Peer = ar_wallet:new(),
    JSON = hb_json:encode(#{ <<"scheduler-admission">> => #{ <<"epoch">> => 2,
        <<"peers">> => [#{ <<"address">> => addr(Peer), <<"policy">> => <<"trusted">>,
            <<"location">> => <<"http://peer.example">> }] } }),
    File = "/tmp/admission-" ++ integer_to_list(erlang:unique_integer([positive])) ++ ".json",
    ok = file:write_file(File, JSON),
    {ok, Loaded} = hb_opts:load(File),
    file:delete(File),
    Opts = maps:merge(test_opts(), Loaded),
    ?assertEqual({trusted, 2}, policy(addr(Peer), Opts)),
    ?assertMatch(#{ <<"location">> := <<"http://peer.example">> }, peer(addr(Peer), Opts)).

trusted_push_admitted_test() ->
    Peer = ar_wallet:new(),
    Opts = with_peer(test_opts(), Peer, <<"trusted">>),
    Target = target(),
    {ok, Admitted} = admit(Target, push(Peer, Target, #{}, Opts), Opts),
    ?assertMatch(#{ <<"admit-policy">> := <<"trusted">>, <<"admit-policy-epoch">> := 3 },
        keys(Admitted, Opts)).

%% A verified scheduler's push waits (503) until its entry is recomputed from
%% the confirmed schedule. The door names the signer by its committer URI,
%% and the follower must take it: it used to crash on it (500 on every push).
verified_push_waits_for_its_entry_test() ->
    Peer = ar_wallet:new(),
    Opts = test_opts(),
    Verified = Opts#{ <<"scheduler-admission">> => #{ <<"peers">> => [
        #{ <<"address">> => addr(Peer), <<"policy">> => <<"verified">>,
           <<"location">> => <<"http://127.0.0.1:1">> }] } },
    Target = target(),
    ?assertEqual(503, status(admit(Target, push(Peer, Target, #{}, Verified), Verified))).

%% A trusted scheduler speaks for the processes it schedules, and for no
%% other: not another node's, not ours.
trusted_peer_cannot_speak_for_another_schedulers_process_test() ->
    Peer = ar_wallet:new(),
    Opts = #{ <<"priv-wallet">> := Own } = with_peer(test_opts(), Peer, <<"trusted">>),
    Target = target(),
    Elsewhere = sender(addr(ar_wallet:new()), Opts),
    Ours = sender(addr(Own), Opts),
    lists:foreach(
        fun(Sender) ->
            Msg = push(Peer, Target, #{ <<"from-process">> => Sender }, Opts),
            ?assert(unadmitted(Msg, admit(Target, Msg, Opts), Opts))
        end,
        [Elsewhere, Ours]).

%% A sender whose definition this node cannot find yet waits while its
%% scheduler has a location to fetch it from, and is unknown without one:
%% refused, never assigned unadmitted, at the door.
unknown_sender_waits_test() ->
    Peer = ar_wallet:new(),
    Opts = with_peer(test_opts(), Peer, <<"trusted">>),
    Target = target(),
    Unknown = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Msg = push(Peer, Target, #{ <<"from-process">> => Unknown }, Opts),
    ?assertEqual(400, status(admit(Target, Msg, Opts))),
    Located = Opts#{ <<"scheduler-admission">> => #{ <<"peers">> => [
        #{ <<"address">> => addr(Peer), <<"policy">> => <<"trusted">>,
           <<"location">> => <<"http://127.0.0.1:1">> }] } },
    ?assertEqual(503, status(admit(Target, Msg, Located))).

%% A signer with no policy admits nothing: the message is scheduled as sent,
%% and its stamps name no process to the contract.
no_policy_signer_passes_unadmitted_test() ->
    Stranger = ar_wallet:new(),
    Opts = test_opts(),
    Target = target(),
    Msg = push(Stranger, Target, #{}, Opts),
    ?assert(unadmitted(Msg, admit(Target, Msg, Opts), Opts)).

%% A wallet's own unreadable stamp is its business (aos
%% `aos_authority_not_trusted_test'): it reaches the process, unadmitted.
wallet_stamp_passes_unadmitted_test() ->
    Opts = test_opts(),
    Msg = hb_message:commit(#{ <<"target">> => <<"x">>, <<"from-process">> => <<"1234">> },
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>),
    ?assert(unadmitted(Msg, admit(<<"x">>, Msg, Opts), Opts)).

%% Any key the node holds is local: the deliverer signs with whichever of
%% them the target names.
held_identity_is_local_test() ->
    Opts = test_opts(),
    Other = ar_wallet:new(),
    ?assertMatch({local, _}, policy(addr(Other),
        Opts#{ <<"identities">> => #{ addr(Other) => #{ <<"priv-wallet">> => Other } } })),
    ?assertMatch({none, _}, policy(addr(ar_wallet:new()), Opts)).

%% A forger claiming a trusted peer's process admits nothing: the stamp is
%% not a signer.
forged_scheduler_stamp_admits_nothing_test() ->
    Peer = ar_wallet:new(),
    Opts = with_peer(test_opts(), Peer, <<"trusted">>),
    Target = target(),
    Forged = push(ar_wallet:new(), Target,
        #{ <<"from-scheduler">> => addr(Peer), <<"from-process">> => sender(addr(Peer), Opts) },
        Opts),
    {ok, Out} = admit(Target, Forged, Opts),
    ?assertEqual(#{}, keys(Out, Opts)).

%% A commitment that does not verify names nobody, whatever the node's
%% `verify_assignments' option said before the door.
tampered_commitment_refused_test() ->
    Peer = ar_wallet:new(),
    Opts = with_peer(test_opts(), Peer, <<"trusted">>),
    Target = target(),
    Msg = push(Peer, Target, #{}, Opts),
    ?assertEqual(403, status(admit(Target, Msg#{ <<"action">> => <<"Mint">> }, Opts))).

%% A policy signer's push that can never be admitted is refused at the
%% door. Assigned unadmitted, it was a 200 with a slot to its deliverer,
%% which finished the entry, and an input its contract ignored: the entry
%% was lost. As an input of another node's schedule (`check/3', the
%% follower's judgement) it admits nothing, as anyone could have put it
%% there.
retargeted_refused_test() ->
    Peer = ar_wallet:new(),
    Opts = with_peer(test_opts(), Peer, <<"trusted">>),
    Msg = push(Peer, target(), #{}, Opts),
    Elsewhere = target(),
    ?assertEqual(400, status(admit(Elsewhere, Msg, Opts))),
    ?assertEqual(none, check(Elsewhere, Msg, Opts)).

ambiguous_stamp_refused_test() ->
    Opts = #{ <<"priv-wallet">> := W } = test_opts(),
    Target = target(),
    Msg = push(W, Target, #{ <<"from_slot">> => 8 }, Opts),
    ?assertEqual(400, status(admit(Target, Msg, Opts))),
    ?assertEqual(none, check(Target, Msg, Opts)).

%% The follower's `retry-after' rides on the door's 503.
refusal_carries_retry_after_test() ->
    ?assertMatch({error, #{ <<"status">> := 503, <<"retry-after">> := 30 }},
        refused(target(), 503, <<"entry not verified yet">>, #{ <<"retry-after">> => 30 })).

%% The scheduler is the signer, not a stamp: a push with no
%% `from-scheduler' (a sender defined by `scheduler-location') is admitted.
scheduler_is_the_signer_not_a_stamp_test() ->
    Opts = #{ <<"priv-wallet">> := W } = test_opts(),
    Target = target(),
    Msg = hb_message:commit(
        maps:remove(<<"from-scheduler">>, hb_message:uncommitted(push(W, Target, #{}, Opts))),
        Opts, <<"httpsig@1.0">>),
    {ok, Admitted} = admit(Target, Msg, Opts),
    ?assertEqual(hb_committer:uri(addr(W)),
        hb_committer:uri(maps:get(<<"admit-scheduler">>, keys(Admitted, Opts)))).

hmac_is_not_a_signer_test() ->
    Opts = #{ <<"priv-wallet">> := W } = test_opts(),
    Msg = push(W, <<"t">>, #{}, Opts),
    ?assertEqual([hb_committer:uri(addr(W))], signers(Msg, Opts)).

admission_id_is_the_entry_not_the_signature_test() ->
    Opts = test_opts(),
    A = #{ <<"admit-process">> => hb_util:human_id(<<0:256>>), <<"admit-slot">> => 25,
        <<"admit-outbox-key">> => <<"1">> },
    % `admit-slot' "25" and 25 name the same entry (contracts narrow with int()).
    ?assertEqual(ids(A, Opts), ids(A#{ <<"admit-slot">> => <<"25">> }, Opts)),
    ?assertNotEqual(ids(A, Opts), ids(A#{ <<"admit-outbox-key">> => <<"2">> }, Opts)),
    ?assertEqual([], ids(#{}, Opts)).

%% A push from a process that node A schedules under its Ed25519 scheduling
%% key (`scheduler-key-type': its `scheduler' identity, beside the node's own
%% RSA key), to a target on another node whose authority A holds no key of:
%% the deliverer's signing path, `lib_process_delivery:sign_opts/2' and
%% `apply_security/4', as A runs it. Returns the sender's definition, its ID,
%% the target, and the signed push.
ed25519_cross_node_push() ->
    Sched = ar_wallet:new(?EDDSA_KEY_TYPE),
    OptsA = (test_opts())#{
        <<"identities">> => #{ <<"scheduler">> => #{ <<"priv-wallet">> => Sched } },
        <<"scheduler-default-commitment-spec">> => <<"ans104@1.0">>
    },
    Sender = hb_message:commit(
        #{ <<"type">> => <<"Process">>, <<"device">> => <<"process@1.0">>,
           <<"scheduler">> => addr(Sched), <<"authority">> => addr(Sched),
           <<"test-random-seed">> => rand:uniform(1 bsl 40) },
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>),
    SenderID = hb_util:human_id(hb_message:id(Sender, all, OptsA)),
    Target = target(),
    TargetProcess = #{ <<"authority">> => [addr(ar_wallet:new())] },
    Origin = (lib_process_delivery:origin(SenderID, Sender, OptsA))#{
        <<"from-slot">> => 7, <<"from-outbox-key">> => <<"1">>,
        <<"from-entry">> => hb_util:human_id(crypto:strong_rand_bytes(32)) },
    Msg = lib_process_delivery:augment_message(Origin,
        #{ <<"target">> => Target, <<"action">> => <<"Credit-Notice">> }, OptsA),
    Signed = lib_process_delivery:apply_security(Msg, TargetProcess, <<"ans104@1.0">>,
        lib_process_delivery:sign_opts(Sender, OptsA)),
    {Sched, Sender, SenderID, Target, Signed}.

%% @doc Node B, which trusts the Ed25519 scheduling key, admits the push as the
%% sending process: it is signed by that key, an ANS-104 Ed25519 item. Signed
%% with node A's own key instead, as the deliverer used to sign whenever the
%% target named no key A holds, it named no process at all.
ed25519_scheduler_push_admitted_test() ->
    {Sched, Sender, SenderID, Target, Signed} = ed25519_cross_node_push(),
    OptsB = with_peer(test_opts(), Sched, <<"trusted">>),
    {ok, _} = hb_cache:write(Sender, OptsB),
    ?assertEqual([hb_committer:uri(addr(Sched))], signers(Signed, OptsB)),
    {ok, Admitted} = admit(Target, Signed, OptsB),
    ?assertMatch(#{ <<"admit-policy">> := <<"trusted">>, <<"admit-process">> := SenderID },
        keys(Admitted, OptsB)),
    ?assertEqual(hb_committer:uri(addr(Sched)),
        hb_committer:uri(maps:get(<<"admit-scheduler">>, keys(Admitted, OptsB)))),
    NodeKeySigned = hb_message:commit(hb_message:uncommitted(Signed),
        #{ <<"priv-wallet">> => ar_wallet:new() }, <<"ans104@1.0">>),
    ?assert(unadmitted(NodeKeySigned, admit(Target, NodeKeySigned, OptsB), OptsB)).

%% @doc Fail closed: a node with no admission for the Ed25519 key, or one that
%% trusts some other key, schedules the same push as sent, naming no process.
ed25519_scheduler_not_in_admission_unadmitted_test() ->
    {_Sched, Sender, _SenderID, Target, Signed} = ed25519_cross_node_push(),
    Bare = test_opts(),
    {ok, _} = hb_cache:write(Sender, Bare),
    ?assert(unadmitted(Signed, admit(Target, Signed, Bare), Bare)),
    Other = with_peer(test_opts(), ar_wallet:new(?EDDSA_KEY_TYPE), <<"trusted">>),
    {ok, _} = hb_cache:write(Sender, Other),
    ?assert(unadmitted(Signed, admit(Target, Signed, Other), Other)).
