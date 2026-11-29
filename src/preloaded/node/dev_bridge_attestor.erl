%%% @doc `bridge-attestor@1.0': this node as one attestor of the PUSD bridge
%%% (paralith-mono products/bridge/BRIDGE_NATIVE.md). Formerly `bridge@1.0' on
%%% the old fork; what it signs and sends is unchanged.
%%%
%%% A background loop, started by the node's `start' hook, that on every pass:
%%%
%%%   1. computes PUSD (`bridgeinfo', `withdrawals') from assignments it
%%%      verified itself;
%%%   2. scans Base (through `evm-rpc@1.0'), Solana and Sui for deposits and
%%%      releases since its cursors;
%%%   3. authors a `Bridge-Mint' root certificate for each unminted deposit;
%%%   4. signs each pending withdrawal for its chain, and each applied change
%%%      it was a prior member for, and serves those signatures from
%%%      `chain-sig' (they are never stored on the root);
%%%   5. authors a `Bridge-Released' root certificate for each release it saw;
%%%   6. relays root credits, and authors root certificates for fast-ledger
%%%      exits (`Ledger-Exit') and ledger moves (`Ledger-Move-Root').
%%%
%%% A committee action is never a per-member vote: each is ONE inline root
%%% certificate (pusd.lua Root-Execute) this member signs, a strict majority
%%% endorses through `root-endorse', and one data-free carrier lands; every
%%% due record is in flight at once, each at most once;
%%%   7. votes on each open membership proposal its operator approved
%%%      (`Attestor-Approve' on PUSD), signing the new set for every chain.
%%%
%%% Succession: when PUSD publishes a `successor' (its set voted to move), the
%%% node moves there, but only if the successor names this PUSD as its
%%% `predecessor' and holds the same set at the same epoch. Where it is is kept
%%% in the `follow-file', so a node that missed several moves walks the chain
%%% one hop per pass. The configured `pusd' is where that walk starts; setting
%%% a different one in the config restarts it from there.
%%%
%%% Every message is committed with the node's own wallet, so the node's address
%%% IS its AO attestor identity. Its Base, Solana and Sui keys live in the
%%% `keys-file', made on first start if absent. The node never pays chain gas:
%%% whoever claims a withdrawal submits the collected signatures.
%%%
%%% Proposals and approvals are made on PUSD by the node's operator, from any
%%% AO wallet; the node only ever signs. Endpoints:
%%%   GET  /~bridge-attestor@1.0/keys    this node's four public keys, to join a set
%%%   GET  /~bridge-attestor@1.0/status  cursors, last pass, last error, RPC hosts
%%%   GET  /~bridge-attestor@1.0/nudge   a bridge transaction was just sent: pass
%%%                                      now, then every `fast-interval' for
%%%                                      `fast-window'
%%%   GET  /~bridge-attestor@1.0/chain-sig?withdrawal=ID | ?proposal=ID
%%%                                      this node's chain signature for a
%%%                                      record its verified replica holds
%%%   POST /~bridge-attestor@1.0/root-endorse signs an author-signed root
%%%                                      certificate after local verification
%%%
%%% Passes run every `interval' while idle, and every `fast-interval' for
%%% `fast-window' after a pass that found new work (a chain event, or a record
%%% to sign or certify that the pass before did not have). Only work found
%%% keeps the node fast. A nudge only brings the next idle pass forward (still
%%% at least `fast-interval' after the last), so anyone may send one: a nudged
%%% pass that finds nothing new makes nudges wait for the next timed pass, so
%%% a stream of them costs at most one extra pass per `interval'.
%%%
%%% `keys' and `status' are answered from rows the loop publishes, never by
%%% the loop. `root-endorse' and a `chain-sig' the last pass did not make go
%%% to the endorser, a process of the loop's own that holds the member's keys
%%% and never waits on a pass: it judges a request against the root replica
%%% as it is when the request arrives (`fresh_view/1'), so a peer endorses a
%%% decision as soon as its own replica shows it, not after its next pass. The
%%% replica has one owner (`replica_owner/0'); the loop and the endorser each
%%% ask it for a bounded slice, so a request waits one slice of a catch-up at
%%% most. Only a signed request of bounded size reaches the endorser, and one
%%% is dropped unanswered once its caller has stopped waiting.
%%%
%%% The cursors and the deposits and releases still waiting are kept in the
%%% `state-file', so a restart picks up where the node left off.
%%%
%%% One rule: the node acts (attests a deposit, signs a release, acknowledges,
%%% votes, follows a successor) only on PUSD state it computed itself from
%%% assignments it verified (`lib_bridge_replica'). It trusts nothing
%%% another node publishes, its own scheduler's included: every attestor,
%%% wherever PUSD runs, reads PUSD the same way. Until a slot verifies there is
%%% nothing to act on; a slot that does not verify is where the replica stays.
%%%
%%% Configuration, under the node option `bridge':
%%%   pusd, scheduler-url (where PUSD's scheduler is reached: transport only,
%%%   nothing it serves is used unverified), replica-dir (default
%%%   `bridge-replica'), interval, fast-interval, fast-window (ms), keys-file,
%%%   state-file, follow-file,
%%%   fast-ledgers => #{ LedgerProcess => #{ node => SchedulerURL } },
%%%   scheduler-device (`scheduler@1.0' or `arweave-scheduler@1.0'),
%%%   arweave-resend-ms (default 18 minutes: when a member publishes a record
%%%   in its author's place), arweave-repost-ms (default 2 minutes: when it
%%%   re-POSTs its own journalled carrier), replica-slice-ms (default 2 s),
%%%   replica-budget-ms (default 20 s: what one pass spends catching replicas up),
%%%   base => #{ rpc | rpc-file, contract, chain-id, from-block, log-range },
%%%   solana => #{ rpc | rpc-file, program, commitment }, sui => #{ rpc, package, bridge }
%%% `rpc-file' names a file holding the RPC URL. Use it: a URL carries its
%%% provider key, and everything under `bridge' is served by
%%% GET /~meta@1.0/info/bridge.
-module(dev_bridge_attestor).
-implements(<<"bridge-attestor@1.0">>).
-export([device_info/1, start/3, status/3, keys/3, nudge/3, root_endorse/3, chain_sig/3]).
-export([successor_ok/3]).
-export([withdrawal_signature/5, minted/3]).
-device_libraries([lib_bridge_replica, lib_arweave_scheduler_blocks, lib_bridge_bls]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(NAME, {<<"bridge-attestor@1.0">>, loop}).
%% What requests read without the loop (the chain signatures the last pass
%% made, the public keys, the status): a flood of readers never queues behind
%% (or delays) a pass.
-define(SERVED, dev_bridge_attestor_served).
-define(RESEND_MS, 60000).
%% Arweave-scheduled root, measured over 1,000 blocks (2051347-2052346,
%% 2026-11-29): a carrier is in the index once it is in a block and two more
%% blocks confirm it, three block intervals: p50 341 s, p90 668 s, p99 1,055 s;
%% plus the 20 s follow. A member that is not a record's author publishes it
%% in the author's place only after that p99 (18 min, was 30): sooner, it
%% would usually land a second carrier beside the author's.
-define(ARWEAVE_RESEND_MS, 1080000).
%% A member re-POSTs its own journalled carrier, the same signed bytes and so
%% the same TXID (`publish_root_certificate/3'), after this: a second POST of
%% one transaction can never land a second carrier, so waiting the takeover
%% window for it only delayed a carrier the gateway had dropped.
-define(ARWEAVE_REPOST_MS, 120000).
%% A fast ledger whose process could not be read is read again after
%% `?LEDGER_FIRST_RETRY_MS', doubling with each failure up to `ledger-retry-ms'
%% (`live_ledgers/2').
-define(LEDGER_FIRST_RETRY_MS, 5000).
-define(LEDGER_RETRY_MS, 600000).
%% Root move certificates planned per lane per pass (`move_root_plans/5').
-define(MOVE_PLAN_LIMIT, 64).
%% How long a caller waits for the loop, and so how long a queued request
%% stays worth answering: the loop drops one older than this unanswered.
-define(CALL_MS, 60000).
%% The most one call to the root replica's owner works before it answers: a
%% pass catching up asks again, slice after slice, so a request queued
%% behind it waits one slice at most.
-define(REPLICA_SLICE_MS, 2000).
%% How long the endorser answers from the view it last fetched: a burst of
%% requests costs one replica call per this, not one each.
-define(VIEW_FRESH_MS, 1000).
%% The largest root-endorse request the loop will see, as the decoded
%% message's external term size. A real one is an ANS-104 intent whose
%% operation fits a carrier (bridge-root caps it at 2,048 bytes): with its
%% 512-byte owner and signature, both encoded, it measures under 8 KiB
%% (root_endorse_bound_test), so twice that refuses nothing legitimate.
-define(ENDORSE_MAX_BYTES, 16384).
-define(AUTHOR_SIGNATURES, [<<"rsa-pss-sha256">>, <<"rsa-pss-sha512">>]).
%% pusd.lua MAX_FAST_LEDGERS: active ledgers, and peers one ledger accepts.
-define(MAX_FAST_LEDGERS, 16).

device_info(_) ->
    #{ exports => [<<"start">>, <<"status">>, <<"keys">>, <<"nudge">>,
        <<"root-endorse">>, <<"chain-sig">>] }.

%%% Endpoints -----------------------------------------------------------------

%% @doc The node `start' hook: spawn the loop once, hand the node message back.
%% Never fails: a bridge problem must not stop the node from booting.
%%
%% The configuration and the loop's options come from `Opts', the node's own
%% message, never from the request: `start' is also reachable over HTTP, and a
%% request must not choose what the loop runs or where it writes. The hook's
%% `hashpath' override is dropped, so the loop runs with the node message as
%% the hook was given it.
start(_Base, Req, Opts) ->
    NodeMsg = hb_maps:get(<<"body">>, Req, Opts, Opts),
    try
        LoopOpts = maps:remove(<<"hashpath">>, Opts),
        case config(LoopOpts) of
            #{ <<"pusd">> := _, <<"scheduler-url">> := _ } = Cfg ->
                case hb_name:lookup(?NAME) of
                    Pid when is_pid(Pid) -> ok;
                    _ ->
                        Pid = spawn(fun() -> init(Cfg, LoopOpts) end),
                        hb_name:register(?NAME, Pid)
                end;
            _ ->
                ?event(bridge, {not_configured})
        end
    catch C:R:T -> ?event(bridge, {start_failed, element(2, failure(C, R, T))})
    end,
    {ok, #{ <<"body">> => NodeMsg }}.

status(_Base, _Req, _Opts) -> served(status).

%% @doc The public keys and possession proof, made once when the loop starts.
keys(_Base, _Req, _Opts) -> served(keys).

served(Row) ->
    try ets:lookup(?SERVED, Row) of
        [{Row, Answer}] -> {ok, json(Answer)};
        [] -> {error, <<"The bridge loop is not running on this node">>}
    catch error:badarg -> {error, <<"The bridge loop is not running on this node">>}
    end.

nudge(_Base, _Req, _Opts) ->
    case hb_name:lookup(?NAME) of
        Pid when is_pid(Pid) -> Pid ! nudge, {ok, json(#{ <<"ok">> => true })};
        _ -> {error, <<"The bridge loop is not running on this node">>}
    end.

%% @doc Endorse an independently signed root operation. The loop chooses its
%% configured root and verified replica; the requester supplies no state or
%% committee. The answer is this member's BLS endorsement, one share of the
%% committee's aggregate: not an on-chain vote or publication, and never a
%% signature by the node's AO wallet.
root_endorse(_Base, Req, Opts) ->
    Candidate = hb_maps:get(<<"certificate">>, Req,
        hb_maps:get(<<"body">>, Req, Req, Opts), Opts),
    Message = case Candidate of
        M when is_map(M) -> M;
        _ -> Req
    end,
    Signed = case endorsable(Message, Opts) of
        true -> hb_message:with_only_committed(Message, Opts);
        false -> refused
    end,
    case Signed of
        {ok, Committed} ->
            case call({root_endorse, Committed, ledger_spawns(Committed, Opts)}) of
                {ok, Endorsement} -> {ok, json(Endorsement)};
                Error -> Error
            end;
        _ -> {error, <<"A signed root operation is required">>}
    end.

%% @doc A registration is endorsed on the registering ledger's own spawn, read
%% by this node, here and not in the loop (a read may wait on the network):
%% from its store, else from the ledger's node as this node's `fast-ledgers'
%% configures it. Only for a `Ledger-Register' whose author is the scheduler
%% it names, and only a ledger this node is configured to read. What comes
%% back is what the spawn's signature vouches for, never the request's.
ledger_spawns(Message, Opts) ->
    try
        Payload = hb_private:reset(hb_message:uncommitted(Message)),
        <<"Ledger-Register">> = root_field(<<"action">>, Payload),
        Ledger = root_field(<<"ledger">>, Payload),
        true = valid_root_address(Ledger),
        Author = root_field(<<"author">>, Payload),
        Author = payload_authority(Payload),
        Cfg = config(Opts),
        [Spec] = [S || {K, S} <- maps:to_list(maps:get(<<"fast-ledgers">>, Cfg, #{})),
            hb_util:to_lower(K) =:= hb_util:to_lower(Ledger)],
        Proc = #{} = lib_bridge_replica:spawned(Ledger, fast_ledger_node(Spec, Cfg), Opts),
        #{Ledger => #{
            root => hb_ao:get(<<"root-token">>, Proc, undefined, Opts),
            module => hb_ao:get(<<"module-commitment">>, Proc, undefined, Opts),
            schedulers => lib_bridge_replica:schedulers(Proc, Opts),
            authority => hb_ao:get(<<"ledger-authority">>, Proc, none, Opts)}}
    catch _:_ -> #{}
    end.

%% @doc What may queue on the loop at all: a request no larger than a real
%% intent can be, carrying an RSA-PSS signature (the only kind an author's
%% intent has). Everything else is refused here, at no cost to the loop.
endorsable(Message, Opts) ->
    try
        true = erlang:external_size(Message) =< ?ENDORSE_MAX_BYTES,
        Commitments = hb_maps:get(<<"commitments">>, Message, #{}, Opts),
        lists:any(fun(C) -> is_map(C) andalso
            lists:member(maps:get(<<"type">>, C, undefined), ?AUTHOR_SIGNATURES)
        end, maps:values(Commitments))
    catch _:_ -> false
    end.

%% @doc This member's own chain signature for one record its verified replica
%% holds: `withdrawal=<id>' (a pending withdrawal's release on its chain) or
%% `proposal=<id>' (an applied membership, migration or administration change
%% it was a prior member for, one signature per chain). What the last pass
%% signed is served from its row; a record it did not have yet is signed by
%% the endorser from the replica as it is now (`chain_sig_now/3'), with the
%% pass's own functions, once per record. A claimer cannot make the node sign
%% anything its pass would not, and a record the replica does not hold costs
%% a lookup.
chain_sig(_Base, Req, Opts) ->
    Query = fun(K) -> hb_maps:get(K, Req, undefined, Opts) end,
    Lookup = case {Query(<<"withdrawal">>), Query(<<"proposal">>)} of
        {W, undefined} when is_binary(W) -> {withdrawal, W};
        {undefined, P} when is_binary(P) -> {proposal, P};
        _ -> invalid
    end,
    case Lookup of
        invalid -> {error, #{<<"status">> => 400, <<"body">> => <<"Name one withdrawal or one proposal">>}};
        _ ->
            case served_chain_sig(Lookup) of
                {ok, Answer} -> {ok, json(Answer)};
                _ ->
                    {Kind, Id} = Lookup,
                    case call({chain_sig, Kind, Id}) of
                        {ok, Answer} -> {ok, json(Answer)};
                        _ -> {error, #{<<"status">> => 404, <<"body">> => <<"No chain signature for that record">>}}
                    end
            end
    end.

%% A request to the endorser. It carries the moment its caller stops waiting,
%% so the endorser never spends work on an answer nobody will read.
call(Msg) ->
    case endorser() of
        Pid when is_pid(Pid) ->
            Ref = make_ref(),
            Pid ! {Msg, self(), Ref, erlang:monotonic_time(millisecond) + ?CALL_MS},
            receive {Ref, Reply} -> Reply after ?CALL_MS -> {error, timeout} end;
        _ ->
            {error, <<"The bridge loop is not running on this node">>}
    end.

json(Term) ->
    #{ <<"content-type">> => <<"application/json">>, <<"body">> => hb_json:encode(Term) }.

%% The running loop's endorser, as the loop publishes it.
endorser() ->
    try ets:lookup(?SERVED, endorser) of
        [{endorser, Pid}] -> Pid;
        [] -> undefined
    catch error:badarg -> undefined
    end.

config(Opts) ->
    case hb_opts:get(bridge, #{}, Opts) of
        Cfg when is_map(Cfg) -> Cfg;
        _ -> #{}
    end.

%%% The loop ------------------------------------------------------------------

init(Cfg0, Opts) ->
    St = initial_state(Cfg0, Opts),
    ?event(bridge, {started, {ao, maps:get(me, St)}}),
    serve({keys, maps:get(public, St)}),
    self() ! pass,
    loop(attach(St)).

initial_state(Cfg0, Opts) ->
    Cfg = rpc_files(load_follow(Cfg0)),
    Keys = load_keys(maps:get(<<"keys-file">>, Cfg, <<"bridge-keys.json">>)),
    Me = hb_util:human_id(ar_wallet:to_address(hb_opts:get(priv_wallet, no_viable_wallet, Opts))),
    {Cursors, Deposits, Releases} = load_state(Cfg),
    St = #{
        cfg => Cfg, opts => Opts, keys => Keys, me => Me,
        cursors => Cursors, deposits => Deposits, releases => Releases, sent => #{},
        last_pass => 0, last_error => null, member => false, namespace => 0,
        timer => undefined, pass_at => 0, fast_until => 0, nudge => ready,
        skipped => #{}
    },
    St#{ public => public_keys(St) }.

%% Every turn of the loop first publishes what `status' answers, so the row is
%% always the state the loop is in.
loop(St) ->
    serve({status, status_view(St)}),
    receive
        pass ->
            Start = os:system_time(millisecond),
            St1 = St#{ timer => undefined, pass_at => Start, found_work => false },
            St2 = try pass(St1)
                  catch C:R:T ->
                      {LastError, Log} = failure(C, R, T),
                      ?event(bridge, Log),
                      St1#{ last_error => LastError }
                  end,
            Now = os:system_time(millisecond),
            St3 = pass_done(Now, St2),
            publish_chain_sigs(St3),
            send_ctx(St3),
            Next = next_interval(maps:get(cfg, St3), maps:get(fast_until, St3), Now),
            loop(St3#{ timer => erlang:send_after(Next, self(), pass) });
        nudge ->
            Now = os:system_time(millisecond),
            case nudge_accept(Now, St) of
                ignore -> loop(St);
                {ok, St1} ->
                    %% No timer means a pass is already queued; a timer that already
                    %% fired has queued one too. Either way that pass is soon enough.
                    Timer = maps:get(timer, St1),
                    case Timer =/= undefined andalso erlang:cancel_timer(Timer) =/= false of
                        true ->
                            Delay = max(0, maps:get(pass_at, St1)
                                + cfg_ms(maps:get(cfg, St1), <<"fast-interval">>, 1000) - Now),
                            loop(St1#{ timer => erlang:send_after(Delay, self(), pass) });
                        false ->
                            loop(St)
                    end
            end;
        {root_publication_done, Pid, Result} ->
            case in_flight(Pid, St) of
                {Key, Monitor} ->
                    erlang:demonitor(Monitor, [flush]),
                    Cleared = landed_publication(Key, St),
                    Next = case Result of
                        {ok, _} -> Cleared#{sent := (maps:get(sent, St))#{Key => os:system_time(millisecond)},
                            root_publication_error => null};
                        _ -> Cleared#{root_publication_error => publication_error(Result)}
                    end,
                    loop(Next);
                _ -> loop(St)
            end;
        {'DOWN', Monitor, process, Pid, _Reason} ->
            case in_flight(Pid, St) of
                {Key, Monitor} -> loop((landed_publication(Key, St))#{
                    root_publication_error => <<"Root certificate publisher stopped; retained for retry">>});
                _ -> loop(St)
            end
    end.

%%% The replica owner and the endorser ---------------------------------------

%% @doc Start the loop's two helpers, linked to it so they stop with it: the
%% one owner of the root replica, and the endorser. Called once, before the
%% first pass.
attach(St) ->
    Owner = spawn_link(fun replica_owner/0),
    St1 = St#{ replica_owner => Owner },
    Endorser = spawn_link(fun() ->
        endorser((maps:with([me, keys, opts, replica_owner], St1))#{
            ctx => none, fresh => none, sigs => #{} })
    end),
    serve({endorser, Endorser}),
    St2 = St1#{ endorser => Endorser },
    send_ctx(St2),
    St2.

%% @doc Every view of a root goes through here, one call at a time, so the
%% loop and the endorser never compute the same replica at once. A call
%% brings the replica forward until its own deadline (`view/2' sets at most
%% `?REPLICA_SLICE_MS' from now) and answers.
replica_owner() ->
    receive
        {view, Pusd, Url, Args, From, Ref} ->
            Reply = try lib_bridge_replica:view(Pusd, Url, Args)
                catch C:R:T -> {not_yet, element(1, failure(C, R, T))}
                end,
            From ! {Ref, Reply},
            replica_owner()
    end.

replica_call(Pusd, Url, Args, St) ->
    case maps:get(replica_owner, St, undefined) of
        Owner when is_pid(Owner), Owner =/= self() ->
            Ref = erlang:monitor(process, Owner),
            Owner ! {view, Pusd, Url, Args, self(), Ref},
            receive
                {Ref, Reply} -> erlang:demonitor(Ref, [flush]), Reply;
                {'DOWN', Ref, process, Owner, _} -> {not_yet, <<"The root replica's owner stopped">>}
            end;
        _ -> lib_bridge_replica:view(Pusd, Url, Args)
    end.

%% What the endorser needs of the loop's state, sent after every pass: the
%% configuration (the root it follows), the deposits and releases its own
%% chain scans found, and the lane decisions its lane replicas planned.
send_ctx(St = #{ endorser := Endorser }) ->
    Endorser ! {ctx, #{
        cfg => maps:get(cfg, St), deposits => maps:get(deposits, St),
        releases => maps:get(releases, St),
        lane_committee => [P || P = {_, #{ <<"action">> := A }} <- maps:get(committee, St, []),
            not lists:member(A, [<<"Bridge-Mint">>, <<"Attestor-Apply">>, <<"Bridge-Released">>])]
    }},
    ok;
send_ctx(_St) -> ok.

%% @doc The endorser: `root-endorse', and a `chain-sig' the last pass had not
%% made, each answered against the replica as it is when it arrives. It holds
%% the member's keys in its own memory; nothing it holds is published.
endorser(E) ->
    receive
        {ctx, Ctx} -> endorser(E#{ ctx := newest_ctx(Ctx) });
        {Request, From, Ref, Deadline} ->
            case erlang:monotonic_time(millisecond) > Deadline of
                % Its caller has stopped waiting: no answer, and no work.
                true -> endorser(E);
                false ->
                    {Reply, E1} =
                        try answer(Request, E)
                        catch _:_ -> {{error, <<"Root certificate endorsement failed">>}, E}
                        end,
                    From ! {Ref, Reply},
                    endorser(E1)
            end
    end.

newest_ctx(Ctx) ->
    receive {ctx, Newer} -> newest_ctx(Newer) after 0 -> Ctx end.

answer({root_endorse, Message}, E) -> answer({root_endorse, Message, #{}}, E);
answer({root_endorse, Message, Spawns}, E) ->
    case fresh_view(E) of
        {none, E1} -> {{error, <<"Verified root state is not available">>}, E1};
        {{View, Replica}, E1} ->
            {endorse(Message, View, Replica, (endorser_st(E1))#{ ledger_spawns => Spawns }), E1}
    end;
answer({chain_sig, Kind, Id}, E) ->
    case fresh_view(E) of
        {none, E1} -> {{error, not_found}, E1};
        {{View, _Replica}, E1} -> chain_sig_now(Kind, Id, View, E1)
    end.

%% The loop-shaped state the pass's own functions read.
endorser_st(#{ ctx := Ctx } = E) -> maps:merge(Ctx, maps:with([me, keys, opts], E)).

%% @doc The root as the replica holds it now: `{{View, Replica}, E}', or
%% `{none, E}' while no slot of it has verified. One replica call serves the
%% requests of `?VIEW_FRESH_MS'.
fresh_view(E = #{ ctx := none }) -> {none, E};
fresh_view(E = #{ ctx := #{ cfg := Cfg } }) ->
    Pusd = maps:get(<<"pusd">>, Cfg),
    Now = erlang:monotonic_time(millisecond),
    case maps:get(fresh, E) of
        {At, Pusd, Fresh} when Now - At < ?VIEW_FRESH_MS -> {Fresh, E};
        _ ->
            St = (endorser_st(E))#{ replica_owner => maps:get(replica_owner, E),
                replica_deadline => Now + cfg_ms(Cfg, <<"replica-slice-ms">>, ?REPLICA_SLICE_MS) },
            case view(Pusd, St) of
                {ok, View, Replica} ->
                    {{View, Replica}, E#{ fresh := {Now, Pusd, {View, Replica}} }};
                {not_yet, _} -> {none, E}
            end
    end.

%% A decision is endorsed only from a root view at the root's head: a view
%% behind it still holds records the root has decided.
endorse(Message, View, Replica, St) ->
    try
        case Replica of
            #{ stopped := null } ->
                root_certificate_approval(Message, View,
                    St#{ committee => request_plans(View, St) });
            _ -> {error, <<"Verified root state is still catching up">>}
        end
    catch _:_ -> {error, <<"Root certificate endorsement failed">>}
    end.

%% @doc The committee decisions this member would author now: what the root
%% view shows as the request arrives (a proposal its operator approved, a
%% deposit its own chain scan found that the root has not minted, a release
%% it saw of a withdrawal still pending), by the pass's own planners, and the
%% lane decisions its last pass planned from its lane replicas. Endorsement
%% used to need the decision in the member's last pass: a peer whose pass had
%% not reached the root slot holding the approvals answered no, and one whose
%% pass was running answered nothing, for up to a pass each (2026-11-29).
request_plans(View, St) ->
    Info = key(<<"bridgeinfo">>, View),
    Withdrawals = case key(<<"withdrawals">>, View) of L when is_list(L) -> L; _ -> [] end,
    Planned = acknowledge(Withdrawals,
        apply_proposals(Info, attest_deposits(Info, St#{ committee => [] }))),
    maps:get(committee, Planned) ++ maps:get(lane_committee, St, []).

%% @doc This member's chain signature for `Kind'/`Id' from `View', made by the
%% pass's own `chain_signatures/4' and kept per record: a record the replica
%% does not hold is not found, and one already signed is not signed again.
chain_sig_now(Kind, Id, View, E = #{ sigs := Sigs }) ->
    St = endorser_st(E),
    Info = key(<<"bridgeinfo">>, View),
    Epoch = hb_util:int(maps:get(<<"epoch">>, Info, 0)),
    Member = lists:any(fun(A) -> maps:get(<<"ao">>, A, <<>>) =:= maps:get(me, St) end,
        maps:get(<<"attestors">>, Info, [])),
    Record = case Kind of
        withdrawal when Member ->
            Ws = case key(<<"withdrawals">>, View) of L when is_list(L) -> L; _ -> [] end,
            [W || W <- Ws, is_map(W), hb_util:bin(maps:get(<<"id">>, W, <<>>)) =:= Id];
        withdrawal -> [];
        proposal ->
            [P || P <- maps:get(<<"proposals">>, Info, []), is_map(P),
                (catch integer_to_binary(hb_util:int(maps:get(<<"id">>, P)))) =:= Id]
    end,
    case {Record, maps:find({Kind, Id}, Sigs)} of
        {[], _} -> {{error, not_found}, E};
        {[R], {ok, {R, Answer}}} -> {Answer, E};
        {[R], _} ->
            Signed = case Kind of
                withdrawal -> chain_signatures(Info, [R], Epoch, St);
                proposal -> chain_signatures(Info#{ <<"proposals">> => [R] }, [], Epoch, St)
            end,
            Answer = chain_sig_answer(Kind, Id, Signed),
            {Answer, E#{ sigs := Sigs#{ {Kind, Id} => {R, Answer} } }};
        _ -> {{error, not_found}, E}
    end.

%% @doc Check the author, committee epoch, actor and next sequence against
%% locally verified state before adding this node's signature. Execution at
%% the root rechecks balances and all action-specific constraints in canonical
%% order. A lane release may certify a rejection receipt when escrow is empty.
root_certificate_approval(Message, View, St = #{cfg := Cfg, opts := Opts, me := Me}) ->
    try
        Root = maps:get(<<"pusd">>, Cfg),
        Root = maps:get(<<"target">>, Message),
        <<"pusd-root/v1">> = maps:get(<<"certificate-version">>, Message),
        Author = maps:get(<<"author">>, Message),
        true = valid_root_address(Author),
        Info = key(<<"bridgeinfo">>, View),
        Members = maps:get(<<"attestors">>, Info),
        Addresses = [maps:get(<<"ao">>, M) || M <- Members],
        true = length(Addresses) =:= length(lists:usort(Addresses)),
        true = lists:member(Me, Addresses),
        Epoch = integer_to_binary(hb_util:int(maps:get(<<"epoch">>, Info))),
        Epoch = maps:get(<<"attestor-epoch">>, Message),
        Payload = hb_private:reset(hb_message:uncommitted(Message)),
        true = maps:fold(fun(K, V, Acc) ->
            Acc andalso is_binary(K) andalso is_binary(V) andalso
                re:run(K, <<"^[a-z][a-z0-9-]*$">>, [{capture, none}]) =:= match
        end, true, Payload),
        AuthorURI = hb_committer:uri(Author, Opts),
        Commitments = hb_maps:get(<<"commitments">>, Message, #{}, Opts),
        Codecs = [<<"httpsig@1.0">>, <<"ans104@1.0">>, <<"tx@1.0">>],
        true = lists:all(fun(C) ->
            lists:member(maps:get(<<"commitment-device">>, C, undefined), Codecs)
        end, maps:values(Commitments)),
        AuthorIDs = [ID || {ID, Commitment} <- maps:to_list(Commitments),
            maps:get(<<"committer">>, Commitment, undefined) =:= AuthorURI,
            lists:member(maps:get(<<"type">>, Commitment, undefined), ?AUTHOR_SIGNATURES),
            lists:member(maps:get(<<"commitment-device">>, Commitment, undefined),
                [<<"httpsig@1.0">>, <<"ans104@1.0">>, <<"tx@1.0">>])],
        true = AuthorIDs =/= [],
        true = hb_message:verify(Message, all, Opts),
        true = hb_message:verify(Message, #{<<"ids">> => AuthorIDs}, Opts),
        Covered = hb_message:committed(Message,
            #{<<"ids">> => AuthorIDs}, Opts),
        true = lists:all(fun(K) -> lists:member(K, Covered) end, maps:keys(Payload)),
        Action = maps:get(<<"action">>, Payload),
        By = root_action_author(Action),
        Account = root_certificate_actor(By, Author, Payload, Info, Addresses),
        % A holder, lane or registrant runs at its account's next sequence; a
        % committee action is keyed by the record it decides and carries none.
        true = case By of
            member -> not maps:is_key(<<"root-sequence">>, Payload);
            _ ->
                Sequence = root_positive_integer(maps:get(<<"root-sequence">>, Payload)),
                Previous = maps:get(Account, root_intents(View), #{}),
                Sequence =:= hb_util:int(maps:get(<<"sequence">>, Previous, 0)) + 1
        end,
        % A holder spends what it holds; a lane release is escrow the root
        % checks; a lane's peers and a registration are what THIS member can
        % read for itself; a committee action is what THIS member saw itself.
        true = case By of
            holder -> root_amount(Action, Payload) =< root_balance(Account, View);
            lane -> lane_evidence(Action, Payload, Info);
            registrant -> registration_evidence(Payload, Info, St);
            member -> committee_evidence(Action, Payload, Info, View, St)
        end,
        % The endorsement is this member's BLS signature over the root
        % domain, and nothing else: the node's AO wallet signs no payload a
        % caller chose.
        Proof = #{} = root_inline_proof(Message, AuthorIDs, Members, St),
        {ok, Proof}
    catch _:_ -> {error, <<"Root operation is not eligible for endorsement">>}
    end.

%% @doc The aggregate balances map is a checkpoint in patch-mode PUSD. A
%% touched account's scalar is the current value, including an explicit zero.
root_balance(Account, View = {State, ROpts}) ->
    case hb_ao:get(<<"balance-", Account/binary>>, State, not_found, ROpts) of
        not_found ->
            % pusd.lua folds balances into `balances-<n>' (BALANCE_BUCKETS);
            % `balances' is only its checkpoint and reads empty.
            % An empty Lua table publishes as `[]', so either may be a list.
            Bucket = as_map(key(<<"balances-", (integer_to_binary(balance_bucket(Account, View)))/binary>>, View)),
            case maps:find(Account, Bucket) of
                {ok, Atoms} -> hb_util:int(Atoms);
                error -> hb_util:int(maps:get(Account, as_map(key(<<"balances">>, View)), 0))
            end;
        Current -> hb_util:int(Current)
    end.

%% The bucket `Account''s balance is in. A root that publishes `buckets'
%% (`{"hash":"p31","balances-":{n0,level,split}}') folds by linear hashing,
%% pusd.lua's `foldBucket'; one without it by the older fixed 256.
balance_bucket(Account, View) ->
    case as_map(key(<<"buckets">>, View)) of
        #{ <<"hash">> := <<"p31">>, <<"balances-">> := G } when is_map(G) ->
            linear_bucket(Account, hb_util:int(maps:get(<<"n0">>, G, 1)),
                hb_util:int(maps:get(<<"level">>, G, 0)), hb_util:int(maps:get(<<"split">>, G, 0)));
        _ -> fold_bucket(Account, 256)
    end.

%% pusd.lua's linear hash: the address's bytes as a base-31 polynomial mod
%% 1000000007; bucket h mod m (m = n0 * 2^level), or h mod 2m below `split'.
linear_bucket(Account, N0, Level, Split) ->
    H = lists:foldl(fun(B, Acc) -> (Acc * 31 + B) rem 1000000007 end, 0, binary_to_list(Account)),
    M = N0 bsl Level,
    case H rem M of
        B when B < Split -> H rem (2 * M);
        B -> B
    end.

%% pusd.lua's older fold rule: the sum of the address's first four bytes mod `N'.
fold_bucket(<<A, B, C, D, _/binary>>, N) -> (A + B + C + D) rem N;
fold_bucket(Address, N) -> lists:sum(binary_to_list(Address)) rem N.

%% The values are packages/sdk folded-keys.mjs `foldedBucket' for the same
%% addresses and geometries (2026-11-25: the wasm-fast root keeps DA9q's
%% 500,000 PUSD in `balances-0' and every Ledger-Enter read it as 0).
linear_fold_balance_test() ->
    DA9q = <<"DA9qhP25ZPz6MHIhO-7aNHDN3LsTAL7yCKYIkqr13Z8">>,
    Tkq = <<"tkqULqMDeHKXCN79Cm_bDIV560JxXl6pBSmdPgxqwSw">>,
    ?assertEqual(0, linear_bucket(DA9q, 1, 0, 0)),
    ?assertEqual(5, linear_bucket(DA9q, 1, 3, 2)),
    ?assertEqual(5, linear_bucket(DA9q, 2, 2, 5)),
    ?assertEqual(6, linear_bucket(Tkq, 1, 3, 2)),
    Geometry = hb_json:encode(#{ <<"hash">> => <<"p31">>,
        <<"balances-">> => #{ <<"n0">> => 1, <<"level">> => 0, <<"split">> => 0 } }),
    Linear = #{ <<"buckets">> => Geometry,
        <<"balances-0">> => hb_json:encode(#{ DA9q => <<"500000000000">> }) },
    ?assertEqual(500000000000, root_balance(DA9q, {Linear, #{}})),
    ?assertEqual(0, root_balance(Tkq, {Linear, #{}})),
    Fixed = #{ <<"balances-", (integer_to_binary(fold_bucket(DA9q, 256)))/binary>> =>
        hb_json:encode(#{ DA9q => <<"7">> }) },
    ?assertEqual(7, root_balance(DA9q, {Fixed, #{}})).

%% Every account's root-intent row: pusd.lua publishes them folded into
%% `rootintents-<n>' (32 buckets); an older root published one `rootintents'.
root_intents(View) ->
    lists:foldl(fun(N, Acc) ->
            maps:merge(Acc, as_map(key(<<"rootintents-", (integer_to_binary(N))/binary>>, View)))
        end, as_map(key(<<"rootintents">>, View)), lists:seq(0, 31)).

as_map(M) when is_map(M) -> M;
as_map(_) -> #{}.

%% @doc This member's endorsement: its BLS signature over the root domain,
%% under the committee's own tag (dev_bridge_root). The current set must
%% register exactly this node's BLS key for it; a changed key must be
%% installed locally before this node can endorse that epoch. Non-ANS
%% requests have no inline encoding.
root_inline_proof(Message, AuthorIDs, Members, #{keys := Keys, me := Me, opts := Opts}) ->
    Commitments = maps:get(<<"commitments">>, Message),
    ANS = [ID || ID <- AuthorIDs,
        maps:get(<<"commitment-device">>, maps:get(ID, Commitments)) =:= <<"ans104@1.0">>],
    [Member] = [M || M <- Members, maps:get(<<"ao">>, M) =:= Me],
    case {ANS, maps:find(<<"bls">>, Member)} of
        {[], _} -> none;
        {_, error} -> none;
        {[IntentID], {ok, Registered}} ->
            {Secret, Public} = maps:get(bls, Keys),
            Registered = <<"0x", (dev_bridge_attestor_sign:hex(Public))/binary>>,
            {ok, Bytes} = hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
                #{<<"path">> => <<"domain">>, <<"root">> => maps:get(<<"target">>, Message),
                    <<"epoch">> => maps:get(<<"attestor-epoch">>, Message),
                    <<"intent-id">> => IntentID}, Opts),
            #{<<"signer">> => Me, <<"intent-id">> => IntentID,
                <<"signature">> => hb_util:encode(blst_nif:sign(Secret, Bytes, lib_bridge_bls:dst()))}
    end;
root_inline_proof(_Message, _AuthorIDs, _Members, _State) -> none.

%% @doc A root amount or sequence uses the same canonical exact range as Lua.
root_positive_integer(Value) when is_binary(Value) ->
    Number = binary_to_integer(Value),
    true = Number > 0 andalso Number < 9007199254740992,
    Value = integer_to_binary(Number),
    Number.

%% @doc A release carries no quantity of its own: its amount is the sum of its
%% moves, in the contract's one spelling (`id:recipient:quantity' joined by
%% `,', ids strictly ascending). Escrow is the contract's check, not ours: an
%% over-escrow batch must still land so every move gets its rejected receipt.
root_amount(<<"Ledger-Release">>, Payload) ->
    release_total(binary:split(maps:get(<<"moves">>, Payload), <<",">>, [global]), 0, 0);
root_amount(_Action, Payload) ->
    root_positive_integer(maps:get(<<"quantity">>, Payload)).

release_total([], _Last, Total) -> Total;
release_total([Entry | Rest], Last, Total) ->
    [Id, Recipient, Quantity] = binary:split(Entry, <<":">>, [global]),
    Sequence = root_positive_integer(Id),
    true = Sequence > Last andalso valid_root_address(Recipient),
    release_total(Rest, Sequence, Total + root_positive_integer(Quantity)).

valid_root_address(Address) when is_binary(Address), byte_size(Address) =:= 43 ->
    re:run(Address, <<"^[A-Za-z0-9_-]+$">>, [{capture, none}]) =:= match;
valid_root_address(_) -> false.

%% @doc Who authors each root action, as pusd.lua's ROOT_ACTIONS says: a
%% holder, a lane's registered authority, the scheduler a registration names,
%% or a committee member. Anything else has no certificate path and is never
%% endorsed.
root_action_author(<<"Transfer">>) -> holder;
root_action_author(<<"Ledger-Enter">>) -> holder;
root_action_author(<<"Bridge-Redeem">>) -> holder;
root_action_author(<<"Ledger-Release">>) -> lane;
root_action_author(<<"Ledger-Accepts">>) -> lane;
root_action_author(<<"Ledger-Register">>) -> registrant;
root_action_author(<<"Bridge-Mint">>) -> member;
root_action_author(<<"Ledger-Exit">>) -> member;
root_action_author(<<"Ledger-Move-Root">>) -> member;
root_action_author(<<"Bridge-Released">>) -> member;
root_action_author(<<"Ledger-Credited">>) -> member;
root_action_author(<<"Attestor-Apply">>) -> member.

%% @doc Match the contract's actor: the account whose sequence the operation
%% runs under. A root actor is the wallet whose signature authored the
%% operation, and only that: an operation carrying `from-*' stamps is never
%% endorsed (pusd.lua refuses it too).
root_certificate_actor(lane, Author, Payload, Info, _Members) ->
    [] = root_delivery_stamps(Payload),
    Lane = maps:get(<<"ledger">>, Payload),
    Ledger = maps:get(Lane, maps:get(<<"ledgers">>, Info)),
    Author = lane_authority(Ledger),
    % pusd.lua ledgerLive: disabled and retired lanes take no certificate.
    true = lists:member(maps:get(<<"status">>, Ledger), [<<"active">>, <<"draining">>]),
    Lane;
%% A registration runs under the ledger it registers, signed by the authority
%% it names, else the scheduler it names (pusd.lua rootAccount, by = "registrant").
root_certificate_actor(registrant, Author, Payload, _Info, _Members) ->
    [] = root_delivery_stamps(Payload),
    Ledger = root_field(<<"ledger">>, Payload),
    true = valid_root_address(Ledger),
    Author = payload_authority(Payload),
    Ledger;
root_certificate_actor(member, Author, Payload, _Info, Members) ->
    [] = root_delivery_stamps(Payload),
    true = lists:member(Author, Members),
    Author;
root_certificate_actor(holder, Author, Payload, _Info, _Members) ->
    [] = root_delivery_stamps(Payload),
    Author.

%% @doc One operation field by its normalised name (case, `-' and `_' do not
%% count), present exactly once; `absent' when no spelling of it is.
root_field(Name, Payload) ->
    case [V || {K, V} <- maps:to_list(Payload), root_name(K) =:= Name] of
        [V] -> V;
        [] -> absent
    end.

%% The wallet that authors a ledger's root certificates (pusd.lua
%% laneAuthority): the `ledger-authority' a registration names, else the
%% scheduler it names. A ledger whose node's Ed25519 key schedules it is
%% registered with its node's RSA wallet as its authority.
payload_authority(Payload) ->
    case root_field(<<"ledgerauthority">>, Payload) of
        Authority when is_binary(Authority), Authority =/= <<>> -> Authority;
        _ -> root_field(<<"ledgerscheduler">>, Payload)
    end.

%% The same for a registered lane, as the root publishes it.
lane_authority(Ledger) ->
    case maps:get(<<"authority">>, Ledger, <<>>) of
        Authority when is_binary(Authority), Authority =/= <<>> -> Authority;
        _ -> maps:get(<<"scheduler">>, Ledger)
    end.

root_name(K) ->
    binary:replace(binary:replace(hb_util:to_lower(K), <<"-">>, <<>>, [global]),
        <<"_">>, <<>>, [global]).

%% @doc A committee certificate is endorsed only if this member would author
%% that same decision itself: the operation equals one of this node's own
%% committee plans from its last pass -- a deposit its chain scan found and the
%% root has not minted, a lane exit, move or credit its own lane replica
%% shows, a release its chain scan saw, a proposal its operator approved. One rule for every committee
%% action. Execution at the root rechecks everything in canonical order.
committee_evidence(_Action, P, _Info, _View, St) ->
    Want = committee_fields(P),
    lists:any(fun({_, Tags}) -> committee_fields(Tags) =:= Want end, maps:get(committee, St, [])).

%% @doc An operation's record fields, names normalised: everything but the
%% certificate's own envelope.
committee_fields(M) ->
    maps:from_list([{root_name(K), V} || {K, V} <- maps:to_list(M),
        not lists:member(root_name(K), [<<"author">>, <<"target">>, <<"certificateversion">>,
            <<"attestorepoch">>, <<"rootsequence">>])]).

%% @doc A lane's own operation, beyond its author (`root_certificate_actor'):
%% a release names escrow the root checks; an acceptance names a peer the
%% root holds (pusd.lua Ledger-Accepts). Adding takes a registered, unretired
%% ledger not yet accepted, while the list has room; removing takes one the
%% list holds. Nothing the root would not change is endorsed.
lane_evidence(<<"Ledger-Release">> = Action, Payload, _Info) ->
    root_amount(Action, Payload) > 0;
lane_evidence(<<"Ledger-Accepts">>, Payload, Info) ->
    true = only_fields(Payload, [<<"action">>, <<"ledger">>, <<"op">>, <<"peer">>]),
    Ledgers = maps:get(<<"ledgers">>, Info),
    Ledger = maps:get(<<"ledger">>, Payload),
    Accepts = maps:get(<<"accepts">>, maps:get(Ledger, Ledgers), []),
    Peer = root_field(<<"peer">>, Payload),
    true = valid_root_address(Peer) andalso Peer =/= Ledger,
    case root_field(<<"op">>, Payload) of
        <<"add">> ->
            PeerRow = maps:get(Peer, Ledgers),
            maps:get(<<"status">>, PeerRow) =/= <<"retired">>
                andalso not lists:member(Peer, Accepts)
                andalso length(Accepts) < ?MAX_FAST_LEDGERS;
        <<"remove">> -> lists:member(Peer, Accepts)
    end.

%% @doc A ledger's self-registration (pusd.lua Ledger-Register), endorsed only
%% on this node's own reading of that ledger's spawn (`ledger_spawns/2'): it
%% names this root as its `root-token', the payload's module as its
%% `module-commitment', and the payload's scheduler as its scheduler. A ledger
%% id the root already holds (registered or retired) is never registered
%% again through us, and a name another scheduler holds is not taken. Fields
%% are exactly ledgerPayload's, in its bounds.
registration_evidence(Payload, Info, St = #{ cfg := Cfg }) ->
    Root = maps:get(<<"pusd">>, Cfg),
    true = only_fields(Payload, [<<"action">>, <<"ledger">>, <<"name">>, <<"module">>,
        <<"ledgerscheduler">>, <<"ledgerauthority">>, <<"schedulerpolicy">>, <<"accepts">>, <<"root">>]),
    Ledger = root_field(<<"ledger">>, Payload),
    Scheduler = root_field(<<"ledgerscheduler">>, Payload),
    Authority = payload_authority(Payload),
    Module = root_field(<<"module">>, Payload),
    Name = root_field(<<"name">>, Payload),
    Policy = root_field(<<"schedulerpolicy">>, Payload),
    true = valid_root_address(Module) andalso valid_root_address(Scheduler)
        andalso valid_root_address(Authority),
    true = is_binary(Name) andalso byte_size(Name) >= 1 andalso byte_size(Name) =< 64,
    true = is_binary(Policy) andalso byte_size(Policy) >= 1 andalso byte_size(Policy) =< 128,
    true = lists:member(root_field(<<"root">>, Payload), [absent, Root]),
    Accepts = case root_field(<<"accepts">>, Payload) of
        absent -> [];
        <<>> -> [];
        List -> binary:split(List, <<",">>, [global])
    end,
    true = lists:all(fun(Peer) -> valid_root_address(Peer) andalso Peer =/= Ledger end, Accepts),
    true = length(lists:usort(Accepts)) =< ?MAX_FAST_LEDGERS,
    Ledgers = maps:get(<<"ledgers">>, Info, #{}),
    false = maps:is_key(Ledger, Ledgers),
    true = lists:all(fun(Row) ->
        maps:get(<<"name">>, Row, undefined) =/= Name
            orelse maps:get(<<"scheduler">>, Row, undefined) =:= Scheduler
    end, maps:values(Ledgers)),
    true = length([R || R <- maps:values(Ledgers),
        maps:get(<<"status">>, R, undefined) =/= <<"retired">>]) < ?MAX_FAST_LEDGERS,
    #{ Ledger := Spawn = #{ root := Root, module := Module, schedulers := Schedulers } } =
        maps:get(ledger_spawns, St, #{}),
    % The authority is the spawn's word, as the scheduler is: what its signed
    % `ledger-authority' names, or its scheduler when it names none.
    true = Authority =:= case maps:get(authority, Spawn, none) of
        none -> Scheduler;
        SpawnAuthority -> SpawnAuthority
    end,
    lists:member(hb_committer:uri(Scheduler), Schedulers).

%% @doc Every field of an operation, names normalised, is one of `Names' or
%% the certificate's own envelope.
only_fields(Payload, Names) ->
    lists:all(fun(K) -> lists:member(K, Names) end, maps:keys(committee_fields(Payload))).

root_delivery_stamps(Payload) ->
    [{N, V} || {K, V} <- maps:to_list(Payload),
        N <- [binary:replace(binary:replace(K, <<"-">>, <<>>, [global]),
            <<"_">>, <<>>, [global])],
        N =/= <<"from">>, byte_size(N) >= 4,
        binary:part(N, 0, 4) =:= <<"from">>].

%% @doc Real author signatures are checked against the local committee and
%% balances. Neither a caller's claimed committee nor another wallet's lane
%% signature can elicit an endorsement.
root_certificate_approval_test() ->
    [AuthorWallet, MemberWallet, LaneWallet] = [ar_wallet:new() || _ <- lists:seq(1, 3)],
    Address = fun(W) -> hb_util:human_id(ar_wallet:to_address(W)) end,
    Author = Address(AuthorWallet),
    Me = Address(MemberWallet),
    LaneAuthority = Address(LaneWallet),
    Root = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Lane = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{<<"priv-wallet">> => MemberWallet, <<"store">> => hb_test_utils:test_store()},
    {Secret, PublicKey} = BlsKey = blst_nif:keygen(<<42:256>>),
    Registered = <<"0x", (binary:encode_hex(PublicKey, lowercase))/binary>>,
    St = #{cfg => #{<<"pusd">> => Root}, opts => Opts, me => Me, keys => #{bls => BlsKey}},
    Info = #{<<"epoch">> => 7, <<"attestors">> => [#{<<"ao">> => Me, <<"bls">> => Registered}],
        <<"ledgers">> => #{Lane => #{<<"scheduler">> => LaneAuthority,
            <<"status">> => <<"active">>}}},
    State = #{<<"bridgeinfo">> => hb_json:encode(Info),
        <<"balances">> => hb_json:encode(#{Author => <<"100">>, Lane => <<"0">>}),
        <<"rootintents">> => <<"{}">>},
    View = {State, Opts},
    Payload = #{<<"certificate-version">> => <<"pusd-root/v1">>,
        <<"target">> => Root, <<"author">> => Author,
        <<"attestor-epoch">> => <<"7">>, <<"action">> => <<"Transfer">>,
        <<"root-sequence">> => <<"1">>, <<"recipient">> => Me,
        <<"quantity">> => <<"50">>},
    Sign = fun(P, W) -> hb_message:commit(P, #{<<"priv-wallet">> => W}, <<"ans104@1.0">>) end,
    Signed = Sign(Payload, AuthorWallet),
    % The answer is the BLS endorsement alone: the node's AO wallet signs
    % nothing a caller chose.
    {ok, Endorsed} = root_certificate_approval(Signed, View, St),
    ?assertEqual([<<"intent-id">>, <<"signature">>, <<"signer">>],
        lists:sort(maps:keys(Endorsed))),
    % No inline encoding without an ANS-104 item; no stamped root actor.
    ?assertMatch({error, _}, root_certificate_approval(
        hb_message:commit(Payload, #{<<"priv-wallet">> => AuthorWallet}), View, St)),
    ?assertMatch({error, _}, root_certificate_approval(
        Sign(Payload#{<<"from-process">> => Lane, <<"from-slot">> => <<"1">>}, AuthorWallet),
        View, St)),
    BalanceKey = hb_util:lowercase_key(<<"balance-", Author/binary>>),
    ?assertMatch({error, _}, root_certificate_approval(Signed,
        {State#{BalanceKey => <<"0">>}, Opts}, St)),
    FreshCredit = State#{<<"balances">> => <<"{}">>, BalanceKey => <<"100">>},
    ?assertMatch({ok, _}, root_certificate_approval(Signed, {FreshCredit, Opts}, St)),
    % pusd.lua folds balances into `balances-<n>' and leaves `balances' empty:
    % the holder's bucket is what the endorsement must read (2026-11-22, the
    % fresh root refused every Ledger-Enter reading 0 from `balances').
    BucketKey = <<"balances-", (integer_to_binary(fold_bucket(Author, 256)))/binary>>,
    Folded = maps:remove(BalanceKey, State#{<<"balances">> => <<"[]">>,
        BucketKey => hb_json:encode(#{Author => <<"100">>})}),
    ?assertMatch({ok, _}, root_certificate_approval(Signed, {Folded, Opts}, St)),
    ?assertMatch({error, _}, root_certificate_approval(Signed,
        {Folded#{BucketKey => <<"{}">>}, Opts}, St)),
    ?assertMatch({error, _}, root_certificate_approval(
        Signed#{<<"quantity">> => <<"90">>}, View, St)),
    ?assertMatch({error, _}, root_certificate_approval(
        Sign(Payload#{<<"quantity">> => <<"101">>}, AuthorWallet), View, St)),
    ?assertMatch({error, _}, root_certificate_approval(
        Sign(Payload#{<<"attestor-epoch">> => <<"6">>}, AuthorWallet), View, St)),
    ?assertMatch({error, _}, root_certificate_approval(
        Sign(Payload#{<<"root-sequence">> => <<"2">>}, AuthorWallet), View, St)),
    ?assertMatch({error, _}, root_certificate_approval(
        Sign(Payload, LaneWallet), View, St)),
    Foreign = {State#{<<"bridgeinfo">> => hb_json:encode(
        Info#{<<"attestors">> => [#{<<"ao">> => Author}]})}, Opts},
    ?assertMatch({error, _}, root_certificate_approval(Signed, Foreign, St)),
    Release = (maps:without([<<"quantity">>, <<"recipient">>], Payload))#{
        <<"action">> => <<"Ledger-Release">>, <<"author">> => LaneAuthority,
        <<"ledger">> => Lane, <<"moves">> => <<"3:", Me/binary, ":500,9:", Author/binary, ":1">>},
    ?assertMatch({ok, _}, root_certificate_approval(Sign(Release, LaneWallet), View, St)),
    lists:foreach(fun(Moves) ->
        ?assertMatch({error, _}, root_certificate_approval(
            Sign(Release#{<<"moves">> => Moves}, LaneWallet), View, St))
    end, [<<>>, <<"3:", Me/binary, ":5,3:", Author/binary, ":1">>,
        <<"9:", Me/binary, ":5,3:", Author/binary, ":1">>,
        <<"3:", Me/binary, ":05">>, <<"3:", Me/binary, ":0">>, <<"03:", Me/binary, ":5">>,
        <<"3:short:5">>, <<"3:", Me/binary, ":5,">>, <<"3:", Me/binary>>]),
    ?assertMatch({error, _}, root_certificate_approval(
        Sign(Release#{<<"author">> => Author}, AuthorWallet), View, St)),
    InlineView = View,
    InlineSt = St,
    WalletItem = hb_message:commit(Payload, #{<<"priv-wallet">> => AuthorWallet}, <<"ans104@1.0">>),
    {ok, #{<<"signature">> := Proof, <<"intent-id">> := IntentID}} =
        root_certificate_approval(WalletItem, InlineView, InlineSt),
    {ok, ProofBytes} = hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
        #{<<"path">> => <<"domain">>, <<"root">> => Root, <<"epoch">> => 7,
            <<"intent-id">> => IntentID}, Opts),
    ?assert(blst_nif:fast_aggregate_verify([PublicKey], ProofBytes, hb_util:decode(Proof), lib_bridge_bls:dst())),
    _ = Secret,
    % A node whose own key is not the one the set registered endorses nothing:
    % after a rotation it cannot sign for a key it no longer holds.
    ?assertMatch({error, _}, root_certificate_approval(WalletItem, InlineView,
        InlineSt#{keys => #{bls => blst_nif:keygen(<<43:256>>)}})).

%% @doc A committee certificate is endorsed only on this member's own evidence,
%% authored by a member, spelled as the authoring node emits it. Each action:
%% the exact evidence endorses; any field it did not see does not.
committee_certificate_approval_test() ->
    [MeWallet, PeerWallet, StrangerWallet] = [ar_wallet:new() || _ <- lists:seq(1, 3)],
    Address = fun(W) -> hb_util:human_id(ar_wallet:to_address(W)) end,
    Me = Address(MeWallet), Peer = Address(PeerWallet), Stranger = Address(StrangerWallet),
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    Root = Id(), Lane = Id(), Lane2 = Id(), Holder = Id(),
    Opts = #{<<"priv-wallet">> => MeWallet, <<"store">> => hb_test_utils:test_store()},
    Seed = <<42:256>>,
    Hex = fun(B) -> <<"0x", (binary:encode_hex(B, lowercase))/binary>> end,
    PeerBase = <<7:256>>,
    Token = <<"0x2222222222222222222222222222222222222222">>,
    To = <<"0x3333333333333333333333333333333333333333">>,
    MyBls = blst_nif:keygen(Seed),
    Members = [#{<<"ao">> => Me, <<"bls">> => Hex(element(2, MyBls)),
            <<"base">> => dev_bridge_attestor_sign:base_address(<<8:256>>)},
        #{<<"ao">> => Peer, <<"bls">> => Hex(element(2, blst_nif:keygen(<<9:256>>))),
            <<"base">> => dev_bridge_attestor_sign:base_address(PeerBase)}],
    Info = #{<<"epoch">> => 7, <<"namespace">> => 3, <<"attestors">> => Members,
        <<"ledgers">> => #{Lane => #{<<"status">> => <<"active">>}, Lane2 => #{<<"status">> => <<"active">>}},
        <<"processed">> => #{<<"base">> => #{<<"floor">> => 2, <<"above">> => []}}},
    W = #{<<"id">> => <<"5">>, <<"chain">> => <<"base">>, <<"status">> => <<"pending">>,
        <<"token">> => Token, <<"to">> => To, <<"amount">> => <<"100">>, <<"sigs">> => #{}},
    State = #{<<"bridgeinfo">> => hb_json:encode(Info), <<"rootintents">> => <<"{}">>,
        <<"withdrawals">> => hb_json:encode([W])},
    LaneState = #{
        <<"laneexits">> => hb_json:encode([#{<<"id">> => <<"4">>, <<"status">> => <<"pending">>,
            <<"account">> => Holder, <<"chain">> => <<"base">>, <<"token">> => Token, <<"to">> => To,
            <<"quantity">> => <<"2000000">>}]),
        <<"lanemoves">> => hb_json:encode([#{<<"id">> => <<"9">>, <<"status">> => <<"pending">>,
            <<"source">> => Lane, <<"destination">> => Lane2, <<"account">> => Holder,
            <<"quantity">> => <<"30">>}])},
    Cfg = #{<<"pusd">> => Root, <<"base">> => #{<<"chain-id">> => 8453,
        <<"contract">> => <<"0x1111111111111111111111111111111111111111">>}},
    St0 = #{cfg => Cfg, opts => Opts, me => Me, keys => #{bls => MyBls, base => <<8:256>>},
        deposits => #{<<"base:3">> => #{kind => deposit, chain => <<"base">>, nonce => 3,
            token => Token, recipient => Holder, amount => <<"500">>}},
        namespace => 3, index => 0, sent => #{},
        skipped => #{}, committee => []},
    View = {State, Opts},
    % This member's own plans, from the real planners: what it endorses.
    LaneRows = fun(K) -> key(K, {LaneState, Opts}) end,
    Own = [{K, T} || {root, K, T} <- exit_plans(Lane, LaneRows(<<"laneexits">>), [])
        ++ move_root_plans(7, Lane, LaneRows(<<"lanemoves">>), [], #{Lane => #{}, Lane2 => #{}})],
    St1 = attest_deposits(Info, St0),
    St = St1#{committee => maps:get(committee, St1) ++ Own},
    Base = #{<<"certificate-version">> => <<"pusd-root/v1">>, <<"target">> => Root,
        <<"author">> => Peer, <<"attestor-epoch">> => <<"7">>},
    Sign = fun(P, Wallet) -> hb_message:commit(P, #{<<"priv-wallet">> => Wallet}, <<"ans104@1.0">>) end,
    Approve = fun(P) -> root_certificate_approval(Sign(P, PeerWallet), View, St) end,
    Refused = fun(P) -> ?assertMatch({error, _}, Approve(P), P) end,
    Mint = Base#{<<"action">> => <<"Bridge-Mint">>, <<"chain">> => <<"base">>,
        <<"deposit-id">> => <<"base:3">>, <<"token">> => Token, <<"recipient">> => Holder,
        <<"quantity">> => <<"500">>},
    ?assertMatch({ok, #{<<"signer">> := Me}}, Approve(Mint)),
    % Spelled as the JS relay emits it, the same record endorses.
    ?assertMatch({ok, _}, Approve(maps:remove(<<"deposit-id">>, Mint#{<<"depositid">> => <<"base:3">>}))),
    lists:foreach(Refused, [Mint#{<<"quantity">> => <<"501">>}, Mint#{<<"recipient">> => Lane},
        Mint#{<<"deposit-id">> => <<"base:03">>}, Mint#{<<"deposit-id">> => <<"base:4">>},
        Mint#{<<"ledger">> => Lane}, Mint#{<<"token">> => string:uppercase(Token)},
        Mint#{<<"root-sequence">> => <<"1">>}]),
    ?assertMatch({error, _}, root_certificate_approval(Sign(Mint#{<<"author">> => Stranger},
        StrangerWallet), View, St)),
    MintedInfo = Info#{<<"processed">> => #{<<"base">> => #{<<"floor">> => 3}}},
    ?assertEqual([], [P || {<<"mint:", _/binary>>, _} = P <- maps:get(committee,
        attest_deposits(MintedInfo, St0))], "a minted deposit is no plan, so no endorsement"),
    Exit = Base#{<<"action">> => <<"Ledger-Exit">>, <<"ledger">> => Lane, <<"exit-id">> => <<"4">>,
        <<"account">> => Holder, <<"chain">> => <<"base">>, <<"token">> => Token,
        <<"recipient">> => To, <<"quantity">> => <<"2000000">>},
    ?assertMatch({ok, _}, Approve(Exit)),
    lists:foreach(Refused, [Exit#{<<"quantity">> => <<"2000001">>}, Exit#{<<"exit-id">> => <<"5">>},
        Exit#{<<"recipient">> => Token}, Exit#{<<"ledger">> => Lane2}]),
    Move = Base#{<<"action">> => <<"Ledger-Move-Root">>, <<"source">> => Lane,
        <<"destination">> => Lane2, <<"move-id">> => <<"9">>, <<"account">> => Holder,
        <<"quantity">> => <<"30">>},
    ?assertMatch({ok, _}, Approve(Move)),
    lists:foreach(Refused, [Move#{<<"destination">> => Root}, Move#{<<"quantity">> => <<"31">>},
        Move#{<<"move-id">> => <<"10">>}]),
    _ = {PeerBase, W},
    % A proposal is endorsed only once this node's operator approved it.
    Proposal = #{<<"id">> => 12, <<"status">> => <<"open">>, <<"approvals">> => #{Peer => true}},
    Apply = Base#{<<"action">> => <<"Attestor-Apply">>, <<"proposal-id">> => <<"12">>},
    ?assertEqual([], [P || {<<"apply:", _/binary>>, _} = P <- maps:get(committee,
        apply_proposals(Info#{<<"proposals">> => [Proposal]}, St0))]),
    Refused(Apply),
    Approved = apply_proposals(Info#{<<"proposals">> => [Proposal#{<<"approvals">> => #{Me => true}}]}, St0),
    ?assertMatch({ok, _}, root_certificate_approval(Sign(Apply, PeerWallet), View,
        St#{committee => maps:get(committee, Approved)})).

%% @doc A ledger registers itself (author: the scheduler it names) and names
%% its own peers (author: its registered scheduler). Endorsed only on this
%% node's own reading of the ledger's spawn and of the verified root.
ledger_registration_approval_test() ->
    [MeWallet, SchedWallet, PeerWallet, StrangerWallet] = [ar_wallet:new() || _ <- lists:seq(1, 4)],
    Address = fun(W) -> hb_util:human_id(ar_wallet:to_address(W)) end,
    Me = Address(MeWallet), Sched = Address(SchedWallet),
    PeerSched = Address(PeerWallet), Stranger = Address(StrangerWallet),
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    Root = Id(), L1 = Id(), L2 = Id(), Module = Id(),
    Opts = #{<<"priv-wallet">> => MeWallet, <<"store">> => hb_test_utils:test_store()},
    BlsKey = blst_nif:keygen(<<42:256>>),
    Registered = <<"0x", (binary:encode_hex(element(2, BlsKey), lowercase))/binary>>,
    L1Row = #{<<"name">> => <<"1">>, <<"scheduler">> => PeerSched, <<"status">> => <<"active">>,
        <<"accepts">> => []},
    Info = #{<<"epoch">> => 7, <<"attestors">> => [#{<<"ao">> => Me, <<"bls">> => Registered}],
        <<"ledgers">> => #{L1 => L1Row}},
    ViewOf = fun(I, Intents) -> {#{<<"bridgeinfo">> => hb_json:encode(I),
        <<"balances">> => <<"{}">>, <<"rootintents">> => hb_json:encode(Intents)}, Opts} end,
    View = ViewOf(Info, #{}),
    Spawn = #{root => Root, module => Module, schedulers => [hb_committer:uri(Sched)]},
    St = #{cfg => #{<<"pusd">> => Root}, opts => Opts, me => Me, keys => #{bls => BlsKey},
        ledger_spawns => #{L2 => Spawn}},
    Sign = fun(P, W) -> hb_message:commit(P, #{<<"priv-wallet">> => W}, <<"ans104@1.0">>) end,
    Base = #{<<"certificate-version">> => <<"pusd-root/v1">>, <<"target">> => Root,
        <<"attestor-epoch">> => <<"7">>},
    % Spelled as pusd-carriers.mjs registerLedgerOperation emits it.
    Register = Base#{<<"author">> => Sched, <<"action">> => <<"Ledger-Register">>,
        <<"ledger">> => L2, <<"name">> => <<"2">>, <<"module">> => Module,
        <<"ledger-scheduler">> => Sched, <<"scheduler-policy">> => <<"scheduler@1.0">>,
        <<"accepts">> => L1, <<"root-sequence">> => <<"1">>},
    Approve = fun(P, W, V, S) -> root_certificate_approval(Sign(P, W), V, S) end,
    ?assertMatch({ok, #{<<"signer">> := Me}}, Approve(Register, SchedWallet, View, St)),
    ?assertMatch({ok, _}, Approve(maps:remove(<<"accepts">>, Register), SchedWallet, View, St)),
    ?assertMatch({ok, _}, Approve(Register#{<<"root">> => Root}, SchedWallet, View, St)),
    RefusedReg = fun(P, W, V, S) -> ?assertMatch({error, _}, Approve(P, W, V, S), P) end,
    % Wrong author: a stranger, or a scheduler the payload does not name.
    RefusedReg(Register#{<<"author">> => Stranger}, StrangerWallet, View, St),
    RefusedReg(Register#{<<"author">> => Stranger, <<"ledger-scheduler">> => Stranger},
        StrangerWallet, View, St),
    RefusedReg(Register, StrangerWallet, View, St),
    % Not what the spawn says: unknown module, another root, another scheduler,
    % or no spawn this node could read at all.
    RefusedReg(Register#{<<"module">> => Id()}, SchedWallet, View, St),
    RefusedReg(Register, SchedWallet, View, St#{ledger_spawns => #{L2 => Spawn#{root => Id()}}}),
    RefusedReg(Register, SchedWallet, View,
        St#{ledger_spawns => #{L2 => Spawn#{schedulers => [hb_committer:uri(PeerSched)]}}}),
    RefusedReg(Register, SchedWallet, View, St#{ledger_spawns => #{}}),
    RefusedReg(Register, SchedWallet, View, maps:remove(ledger_spawns, St)),
    % Squatting: an id the root holds, under any scheduler or retired; a name
    % another scheduler holds.
    lists:foreach(fun(Row) ->
        RefusedReg(Register, SchedWallet, ViewOf(Info#{<<"ledgers">> => #{L1 => L1Row, L2 => Row}}, #{}), St)
    end, [L1Row#{<<"scheduler">> => Sched}, L1Row#{<<"scheduler">> => PeerSched},
        L1Row#{<<"scheduler">> => Sched, <<"status">> => <<"retired">>}]),
    RefusedReg(Register#{<<"name">> => <<"1">>}, SchedWallet, View, St),
    % Stamps, sequence, envelope and field bounds.
    RefusedReg(Register#{<<"from-process">> => L1, <<"from-slot">> => <<"1">>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"root-sequence">> => <<"2">>}, SchedWallet, View, St),
    RefusedReg(maps:remove(<<"root-sequence">>, Register), SchedWallet, View, St),
    RefusedReg(Register#{<<"attestor-epoch">> => <<"6">>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"root">> => Id()}, SchedWallet, View, St),
    RefusedReg(Register#{<<"status">> => <<"active">>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"accepts">> => <<L1/binary, ",", L2/binary>>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"accepts">> => <<L1/binary, ",">>}, SchedWallet, View, St),
    RefusedReg(Register#{<<"name">> => binary:copy(<<"x">>, 65)}, SchedWallet, View, St),
    RefusedReg(Register#{<<"scheduler-policy">> => <<>>}, SchedWallet, View, St),
    % A ledger its node's Ed25519 key schedules: its spawn names the node's RSA
    % wallet as `ledger-authority', its registration names both, and the
    % authority signs. Its scheduler is no author at the root.
    [EdWallet, AuthWallet] = [ar_wallet:new(), ar_wallet:new()],
    EdSched = Address(EdWallet), Auth = Address(AuthWallet),
    SplitSpawn = Spawn#{schedulers => [hb_committer:uri(EdSched)], authority => Auth},
    SplitSt = St#{ledger_spawns => #{L2 => SplitSpawn}},
    Split = Register#{<<"author">> => Auth, <<"ledger-scheduler">> => EdSched,
        <<"ledger-authority">> => Auth},
    ?assertMatch({ok, _}, Approve(Split, AuthWallet, View, SplitSt)),
    RefusedReg(Split#{<<"author">> => EdSched}, EdWallet, View, SplitSt),
    RefusedReg(Split, AuthWallet, View, St#{ledger_spawns => #{L2 => SplitSpawn#{authority => Stranger}}}),
    RefusedReg(Split, AuthWallet, View, St#{ledger_spawns => #{L2 => maps:remove(authority, SplitSpawn)}}),
    RefusedReg(Split#{<<"author">> => Stranger, <<"ledger-authority">> => Stranger},
        StrangerWallet, View, SplitSt),
    % Its next sequence after the registration landed.
    ?assertMatch({ok, _}, Approve(Register#{<<"root-sequence">> => <<"2">>}, SchedWallet,
        ViewOf(Info, #{L2 => #{<<"sequence">> => 1}}), St)),
    % Ledger-Accepts: L2, registered under Sched, opts in to L1.
    L2Row = #{<<"name">> => <<"2">>, <<"scheduler">> => Sched, <<"status">> => <<"active">>,
        <<"accepts">> => []},
    Both = fun(Row2) -> Info#{<<"ledgers">> => #{L1 => L1Row, L2 => Row2}} end,
    AView = fun(Row2) -> ViewOf(Both(Row2), #{L2 => #{<<"sequence">> => 1}}) end,
    Accept = Base#{<<"author">> => Sched, <<"action">> => <<"Ledger-Accepts">>, <<"ledger">> => L2,
        <<"op">> => <<"add">>, <<"peer">> => L1, <<"root-sequence">> => <<"2">>},
    NoSpawn = maps:remove(ledger_spawns, St),
    ?assertMatch({ok, _}, Approve(Accept, SchedWallet, AView(L2Row), NoSpawn)),
    ?assertMatch({ok, _}, Approve(Accept#{<<"op">> => <<"remove">>}, SchedWallet,
        AView(L2Row#{<<"accepts">> => [L1]}), NoSpawn)),
    ?assertMatch({ok, _}, Approve(Accept, SchedWallet, AView(L2Row#{<<"status">> => <<"draining">>}), NoSpawn)),
    RefusedAcc = fun(P, W, V) -> ?assertMatch({error, _}, Approve(P, W, V, NoSpawn), P) end,
    % Only the lane's registered scheduler, of a live lane.
    RefusedAcc(Accept#{<<"author">> => PeerSched}, PeerWallet, AView(L2Row)),
    RefusedAcc(Accept, StrangerWallet, AView(L2Row)),
    RefusedAcc(Accept, SchedWallet, AView(L2Row#{<<"status">> => <<"disabled">>})),
    RefusedAcc(Accept, SchedWallet, AView(L2Row#{<<"status">> => <<"retired">>})),
    RefusedAcc(Accept, SchedWallet, ViewOf(Info, #{L2 => #{<<"sequence">> => 1}})),
    % The peer: registered, unretired, another ledger, not yet accepted.
    RefusedAcc(Accept#{<<"peer">> => Id()}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"peer">> => L2}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept, SchedWallet, ViewOf((Both(L2Row))#{<<"ledgers">> => #{L2 => L2Row,
        L1 => L1Row#{<<"status">> => <<"retired">>}}}, #{L2 => #{<<"sequence">> => 1}})),
    RefusedAcc(Accept, SchedWallet, AView(L2Row#{<<"accepts">> => [L1]})),
    RefusedAcc(Accept#{<<"op">> => <<"remove">>}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"op">> => <<"replace">>}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"from-process">> => L1, <<"from-slot">> => <<"1">>}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"root-sequence">> => <<"1">>}, SchedWallet, AView(L2Row)),
    RefusedAcc(Accept#{<<"quantity">> => <<"1">>}, SchedWallet, AView(L2Row)),
    % A split lane: its registered authority opts in for it; its scheduler cannot.
    SplitRow = L2Row#{<<"scheduler">> => EdSched, <<"authority">> => Auth},
    ?assertMatch({ok, _}, Approve(Accept#{<<"author">> => Auth}, AuthWallet, AView(SplitRow), NoSpawn)),
    RefusedAcc(Accept#{<<"author">> => EdSched}, EdWallet, AView(SplitRow)),
    % A row with no authority is its scheduler's, as before.
    ?assertMatch({ok, _}, Approve(Accept, SchedWallet, AView(L2Row#{<<"authority">> => <<>>}), NoSpawn)).

%% @doc The spawn evidence is read from the ledger's own signed spawn, for a
%% configured ledger only (its config key lowercased, as node config arrives),
%% and only for a registration whose author is the scheduler it names.
ledger_spawns_test() ->
    [OwnerWallet, SchedWallet] = [ar_wallet:new(), ar_wallet:new()],
    Sched = hb_util:human_id(ar_wallet:to_address(SchedWallet)),
    Root = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Module = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Store = hb_test_utils:test_store(),
    Opts0 = #{<<"priv-wallet">> => OwnerWallet, <<"store">> => Store},
    Proc = hb_message:commit(#{<<"type">> => <<"Process">>, <<"scheduler">> => Sched,
        <<"root-token">> => Root, <<"module-commitment">> => Module,
        <<"pusd-kind">> => <<"fast-ledger">>}, Opts0, <<"ans104@1.0">>),
    {ok, _} = hb_cache:write(Proc, Opts0),
    Ledger = hb_message:id(Proc, all, Opts0),
    Opts = Opts0#{<<"bridge">> => #{<<"pusd">> => Root, <<"scheduler-url">> => <<"http://127.0.0.1:1">>,
        <<"fast-ledgers">> => #{hb_util:to_lower(Ledger) => #{<<"node">> => <<"http://127.0.0.1:1">>}}}},
    Sign = fun(P, W) -> hb_message:commit(P, #{<<"priv-wallet">> => W}, <<"ans104@1.0">>) end,
    Register = #{<<"author">> => Sched, <<"action">> => <<"Ledger-Register">>, <<"ledger">> => Ledger,
        <<"ledger-scheduler">> => Sched},
    ?assertEqual(#{Ledger => #{root => Root, module => Module, schedulers => [hb_committer:uri(Sched)],
            authority => none}},
        ledger_spawns(Sign(Register, SchedWallet), Opts)),
    % A spawn that names its `ledger-authority' (an Ed25519-scheduled ledger):
    % read from the signed spawn, and only that authority may register it.
    AuthWallet = ar_wallet:new(),
    Auth = hb_util:human_id(ar_wallet:to_address(AuthWallet)),
    Split = hb_message:commit(#{<<"type">> => <<"Process">>, <<"scheduler">> => Sched,
        <<"root-token">> => Root, <<"module-commitment">> => Module, <<"ledger-authority">> => Auth,
        <<"pusd-kind">> => <<"fast-ledger">>}, Opts0, <<"ans104@1.0">>),
    {ok, _} = hb_cache:write(Split, Opts0),
    SplitLedger = hb_message:id(Split, all, Opts0),
    SplitOpts = Opts#{<<"bridge">> => #{<<"pusd">> => Root, <<"scheduler-url">> => <<"http://127.0.0.1:1">>,
        <<"fast-ledgers">> => #{hb_util:to_lower(SplitLedger) => #{<<"node">> => <<"http://127.0.0.1:1">>}}}},
    SplitRegister = #{<<"author">> => Auth, <<"action">> => <<"Ledger-Register">>, <<"ledger">> => SplitLedger,
        <<"ledger-scheduler">> => Sched, <<"ledger-authority">> => Auth},
    ?assertEqual(#{SplitLedger => #{root => Root, module => Module, schedulers => [hb_committer:uri(Sched)],
            authority => Auth}},
        ledger_spawns(Sign(SplitRegister, AuthWallet), SplitOpts)),
    ?assertEqual(#{}, ledger_spawns(Sign(SplitRegister#{<<"author">> => Sched}, SchedWallet), SplitOpts)),
    ?assertEqual(#{}, ledger_spawns(Sign(Register#{<<"author">> => Root}, SchedWallet), Opts)),
    ?assertEqual(#{}, ledger_spawns(Sign(Register#{<<"action">> => <<"Ledger-Accepts">>}, SchedWallet), Opts)),
    ?assertEqual(#{}, ledger_spawns(Sign(Register, SchedWallet),
        Opts#{<<"bridge">> => #{<<"pusd">> => Root, <<"fast-ledgers">> => #{}}})),
    Unknown = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertEqual(#{}, ledger_spawns(Sign(Register#{<<"ledger">> => Unknown}, SchedWallet),
        Opts#{<<"bridge">> => #{<<"pusd">> => Root, <<"scheduler-url">> => <<"http://127.0.0.1:1">>,
            <<"fast-ledgers">> => #{Unknown => #{<<"node">> => <<"http://127.0.0.1:1">>}}}})).

root_endorse_endpoint_test_() ->
    {timeout, 120, fun root_endorse_endpoint/0}.

%% @doc The public device endpoint obtains state from a real independently
%% replayed process. A claimed balance supplied in the request is irrelevant.
root_endorse_endpoint() ->
    hb:init(),
    Opts = (ao_test_opts())#{<<"scheduler-publish-remote">> => false,
        <<"scheduling-mode">> => local_confirmation},
    Me = hb_util:human_id(ar_wallet:to_address(maps:get(<<"priv-wallet">>, Opts))),
    AuthorWallet = ar_wallet:new(),
    Author = hb_util:human_id(ar_wallet:to_address(AuthorWallet)),
    Dir = <<"/tmp/root-endorsement-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>>,
    ok = file:make_dir(Dir),
    NodeKeys = load_keys(<<Dir/binary, "/keys.json">>),
    {_, BlsPublic} = maps:get(bls, NodeKeys),
    Info = hb_json:encode(#{<<"epoch">> => 7,
        <<"attestors">> => [#{<<"ao">> => Me,
            <<"bls">> => <<"0x", (binary:encode_hex(BlsPublic, lowercase))/binary>>}], <<"ledgers">> => #{}}),
    Balances = hb_json:encode(#{Author => <<"100">>, Me => <<"100">>}),
    Script = <<"function compute(base, req) base.bridgeinfo = '", Info/binary,
        "'; base.balances = '", Balances/binary,
        "'; base.rootintents = '{}'; return base end">>,
    Process = hb_message:commit(#{<<"device">> => <<"process@1.0">>,
        <<"execution-device">> => <<"lua@5.3a">>,
        <<"scheduler-device">> => <<"scheduler@1.0">>,
        <<"scheduler-location">> => Me, <<"authority">> => [Me],
        <<"module">> => #{<<"content-type">> => <<"application/lua">>,
            <<"body">> => Script}}, Opts),
    {ok, _} = hb_cache:write(Process, Opts),
    Root = hb_message:id(Process, all, Opts),
    Node = hb_http_server:start_node(Opts),
    Cfg = (ao_test_cfg(Root, Dir))#{<<"scheduler-url">> => url(Node),
        <<"replica-dir">> => <<Dir/binary, "/replica">>},
    St = initial_state(Cfg, Opts),
    schedule_as(AuthorWallet, #{<<"action">> => <<"Ping">>}, Root, Opts),
    % The loop with its helpers, and no pass: none is ever sent to it.
    Loop = spawn(fun() -> loop(attach(St)) end),
    hb_name:register(?NAME, Loop),
    hb_util:wait_until(fun() -> is_pid(endorser()) end, 2000),
    try
        Payload = #{<<"certificate-version">> => <<"pusd-root/v1">>,
            <<"target">> => Root, <<"author">> => Author,
            <<"attestor-epoch">> => <<"7">>, <<"action">> => <<"Transfer">>,
            <<"root-sequence">> => <<"1">>, <<"recipient">> => Me,
            <<"quantity">> => <<"50">>},
        Run = fun(P) ->
            Signed = hb_message:commit(P, #{<<"priv-wallet">> => AuthorWallet}, <<"ans104@1.0">>),
            hb_ao:resolve(#{<<"device">> => <<"bridge-attestor@1.0">>},
                #{<<"path">> => <<"root-endorse">>, <<"certificate">> => Signed,
                    <<"balances">> => #{Author => <<"1000000">>}}, Opts)
        end,
        % No pass has run: the endorser verifies the root itself, as the
        % request arrives, and endorses from that.
        ?assertNot(filelib:is_dir(<<Dir/binary, "/replica">>)),
        % The JSON answer resolves to the proof alone: no AO-wallet certificate.
        % Packaged, the answer stays the JSON body; loose, it resolves to a map.
        Endorsement = case Run(Payload) of
            {ok, #{<<"body">> := JSON}} -> hb_json:decode(JSON);
            {ok, Map} -> Map
        end,
        ?assertMatch(#{<<"signature">> := _, <<"intent-id">> := _}, Endorsement),
        ?assertNot(maps:is_key(<<"certificate">>, Endorsement)),
        ?assertMatch({error, _}, Run(Payload#{<<"quantity">> => <<"101">>})),
        WalletItem = hb_message:commit(Payload,
            #{<<"priv-wallet">> => AuthorWallet}, <<"ans104@1.0">>),
        Item = hb_message:convert(WalletItem, <<"ans104@1.0">>, Opts),
        Bytes = ar_bundles:serialize(Item),
        Endpoint = binary_to_list(<<(url(Node))/binary, "/~bridge-attestor@1.0/root-endorse">>),
        {ok, {{_, 200, _}, _, ResponseBody}} = httpc:request(post,
            {Endpoint, [{"accept", "application/json"}], "application/ans104", Bytes},
            [{timeout, 60000}], [{body_format, binary}]),
        HTTPProof = maps:with([<<"signer">>, <<"intent-id">>, <<"signature">>],
            hb_json:decode(ResponseBody)),
        IntentID = hb_util:human_id(Item#tx.id),
        ?assertEqual(IntentID, maps:get(<<"intent-id">>, HTTPProof)),
        {ok, Domain} = hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
            #{<<"path">> => <<"domain">>, <<"root">> => Root, <<"epoch">> => 7,
                <<"intent-id">> => IntentID}, Opts),
        ?assert(blst_nif:fast_aggregate_verify([BlsPublic], Domain,
            hb_util:decode(maps:get(<<"signature">>, HTTPProof)), lib_bridge_bls:dst())),
        CodecProof = fetch_root_proof(url(Node), WalletItem, Opts),
        ?assertEqual(HTTPProof, CodecProof),
        Committee = [#{<<"ao">> => Me,
            <<"bls">> => <<"0x", (binary:encode_hex(BlsPublic, lowercase))/binary>>}],
        ?assertMatch({ok, #{<<"tags">> := _}},
            collect_root_carrier(Root, 7, Committee, WalletItem, St)),
        JournalFile = <<Dir/binary, "/public-root-journal">>,
        PublicState = #{intent => WalletItem},
        save_root_publication(JournalFile, PublicState),
        {ok, JournalBytes} = file:read_file(JournalFile),
        ?assertEqual(PublicState, binary_to_term(JournalBytes, [safe])),
        root_publisher_retry_check(Root, St, hb_json:decode(Info), Opts)
    after
        stop_and_wait(Loop),
        hb_name:unregister(?NAME)
    end,
    % Each loop serves its own status, so these run with no other loop alive.
    root_publisher_lifecycle_check(St).

stop_and_wait(Pid) ->
    Monitor = erlang:monitor(process, Pid),
    exit(Pid, shutdown),
    receive {'DOWN', Monitor, process, Pid, _} -> ok after 2000 -> error(loop_outlived_stop) end.

%% @doc Exercise the actual signed carrier and HTTP submission without paying
%% for an L1 transaction. The gateway fixture rejects its first POST; a fresh
%% worker state must reuse the durable carrier without requesting a new price,
%% anchor, or endorsement after that uncertain/failed broadcast.
root_publisher_retry_check(Root, St, Info, Opts) ->
    Counter = atomics:new(1, []),
    StateFile = maps:get(<<"state-file">>, maps:get(cfg, St)),
    Journal = <<StateFile/binary, ".root-", (hb_util:human_id(crypto:hash(sha256,
        <<Root/binary, "retry-check">>)))/binary>>,
    {Gateway, GatewayOpts} = hb_mock_server:start_arweave_gateway(#{
        price => {200, <<"1">>},
        tx_anchor => {200, hb_util:human_id(<<7:256>>)},
        tx => fun(Req) ->
            {ok, SavedBytes} = file:read_file(Journal),
            #{carrier := SavedCarrier} = binary_to_term(SavedBytes, [safe]),
            Posted = ar_tx:json_struct_to_tx(hb_json:decode(maps:get(<<"body">>, Req))),
            ?assertEqual(SavedCarrier#tx.id, Posted#tx.id),
            ?assertEqual(SavedCarrier#tx.signature, Posted#tx.signature),
            ?assert(ar_tx:verify(Posted)),
            case atomics:add_get(Counter, 1, 1) of
                1 -> {429, <<"Retry later">>};
                _ -> {200, <<"OK">>}
            end
        end}),
    PublisherOpts = maps:merge(Opts, GatewayOpts),
    Publisher = St#{opts := PublisherOpts, root_certificate_info => Info},
    Tags = #{<<"action">> => <<"Transfer">>, <<"recipient">> => Root,
        <<"quantity">> => <<"50">>, <<"rootsequence">> => <<"1">>},
    try
        ?assertMatch({error, _}, publish_root_certificate(<<"retry-check">>, Tags, Publisher)),
        [First] = hb_mock_server:get_requests(tx, 1, Gateway),
        % The fixture's 429 cools the gateway node-wide (`hb_http_gate'); this
        % checks the journal's reuse, not the cooldown.
        hb_http_gate:reset(),
        Fresh = (initial_state(maps:get(cfg, St), PublisherOpts))#{root_certificate_info => Info},
        ?assertMatch({ok, _}, publish_root_certificate(<<"retry-check">>, Tags, Fresh)),
        [First, Second] = hb_mock_server:get_requests(tx, 2, Gateway),
        ?assertEqual(maps:get(<<"body">>, First), maps:get(<<"body">>, Second)),
        WireTX = ar_tx:json_struct_to_tx(hb_json:decode(maps:get(<<"body">>, Second))),
        WireTags = maps:from_list(WireTX#tx.tags),
        ?assertMatch({ok, _}, hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
            #{<<"path">> => <<"verify">>, <<"root">> => Root, <<"epoch">> => 7,
                <<"committee">> => maps:get(<<"attestors">>, Info),
                <<"intent-id">> => maps:get(<<"Intent-Id">>, WireTags),
                <<"operation">> => maps:get(<<"Root-Operation">>, WireTags),
                <<"authorization">> => maps:get(<<"Root-Authorization">>, WireTags),
                <<"endorsements">> => maps:get(<<"Root-Endorsements">>, WireTags)}, Opts)),
        ?assertEqual(1, length(hb_mock_server:get_requests(Gateway, price))),
        ?assertEqual(1, length(hb_mock_server:get_requests(Gateway, tx_anchor))),
        % The key names the root sequence: a later plan for it reposts the
        % journalled carrier rather than signing a competing one.
        ?assertMatch({ok, _}, publish_root_certificate(<<"retry-check">>,
            Tags#{<<"quantity">> => <<"51">>}, Fresh)),
        [_, _, Third] = hb_mock_server:get_requests(tx, 3, Gateway),
        ?assertEqual(maps:get(<<"body">>, First), maps:get(<<"body">>, Third))
    after hb_mock_server:stop(Gateway)
    end.

%% @doc A failed worker leaves a responsive attestor and a visible error; a
%% successful worker clears that error. Stopping the attestor stops its worker.
root_publisher_lifecycle_check(St) ->
    Parent = self(),
    Start = fun() ->
        Loop = spawn(fun() ->
            LoopPid = self(),
            {Worker, Monitor} = spawn_monitor(fun() ->
                watch_root_publisher_parent(LoopPid),
                receive
                    crash -> exit(test_worker_failure);
                    finish -> LoopPid ! {root_publication_done, self(), {ok, posted}}
                end
            end),
            Parent ! {publisher_ready, LoopPid, Worker},
            loop(St#{root_publications => #{<<"test-job">> => {Worker, Monitor}},
                root_publication_error => <<"prior failure">>})
        end),
        receive {publisher_ready, Loop, Worker} ->
            hb_util:wait_until(fun() -> element(1, served(status)) =:= ok end, 2000),
            {Loop, Worker}
        after 1000 -> error(publisher_start_timeout)
        end
    end,
    % The served row is rewritten on every turn of the loop that owns it.
    Status = fun(_Pid) ->
        {ok, #{<<"body">> := JSON}} = status(#{}, #{}, #{}),
        hb_json:decode(JSON)
    end,
    lists:foreach(fun(Outcome) ->
        {Loop, Worker} = Start(),
        try
            Worker ! Outcome,
            hb_util:wait_until(fun() ->
                maps:get(<<"root-publication-running">>, Status(Loop)) =:= false
            end, 2000),
            Result = Status(Loop),
            ?assertEqual(false, maps:get(<<"root-publication-running">>, Result)),
            case Outcome of
                finish -> ?assertEqual(null, maps:get(<<"root-publication-error">>, Result));
                crash -> ?assertNotEqual(null, maps:get(<<"root-publication-error">>, Result))
            end
        after stop_and_wait(Loop)
        end
    end, [crash, finish]),
    {Loop, Worker} = Start(),
    Monitor = erlang:monitor(process, Worker),
    exit(Loop, shutdown),
    receive {'DOWN', Monitor, process, Worker, _} -> ok
    after 2000 -> error(publisher_outlived_attestor)
    end.

%% A failed pass: what `status' shows, and what is logged. Neither carries a
%% URL (RPC URLs hold API keys), a map (the node's options hold its wallet) or
%% a call's arguments: class, reason and module:function/arity:line only.
failure(C, R, T) ->
    Reason = scrub(R),
    Frames = [frame(F) || F <- T],
    Shown = iolist_to_binary(io_lib:format("~0p:~0p ~0p", [
        C, Reason, lists:sublist(Frames, 3)
    ])),
    {binary:part(Shown, 0, min(512, byte_size(Shown))),
        {pass_failed, C, Reason, Frames}}.

frame({M, F, A, Loc}) ->
    Arity = case A of N when is_integer(N) -> N; Args -> length(Args) end,
    {M, F, Arity, proplists:get_value(line, Loc)};
frame(_) -> unknown.

scrub(B) when is_binary(B) ->
    case binary:match(B, <<"://">>) of
        nomatch -> B;
        _ ->
            case catch uri_string:parse(B) of
                #{ host := H } when is_binary(H) -> <<"<url ", H/binary, ">">>;
                _ -> <<"<url>">>
            end
    end;
scrub(M) when is_map(M) -> {map, maps:size(M)};
scrub([H | T]) -> [scrub(H) | scrub(T)];
scrub(T) when is_tuple(T) -> list_to_tuple(scrub(tuple_to_list(T)));
scrub(X) -> X.

%% Fast while the last pass that found new work is recent, idle otherwise.
next_interval(Cfg, FastUntil, Now) when Now < FastUntil -> cfg_ms(Cfg, <<"fast-interval">>, 1000);
next_interval(Cfg, _FastUntil, _Now) -> cfg_ms(Cfg, <<"interval">>, 5000).

cfg_ms(Cfg, Key, Default) -> hb_util:int(maps:get(Key, Cfg, Default)).

%% A nudge brings the next idle pass forward, once: `nudge' is `ready' until
%% one does (`pending'), and a nudged pass that finds no new work leaves it
%% `spent' until a timed pass runs. While fast, passes are already as soon as
%% they can be, so a nudge has nothing to bring forward.
nudge_accept(Now, St = #{ nudge := ready, fast_until := FastUntil }) when Now >= FastUntil ->
    {ok, St#{ nudge := pending }};
nudge_accept(_Now, _St) -> ignore.

%% After a pass: only new work, or a replica the budget cut short, keeps (or
%% makes) the node fast.
pass_done(Now, St = #{ cfg := Cfg, nudge := Nudge }) ->
    Work = maps:get(found_work, St, false) orelse maps:get(replicas_behind, St, false),
    FastUntil = case Work of
        true -> Now + cfg_ms(Cfg, <<"fast-window">>, 120000);
        false -> maps:get(fast_until, St)
    end,
    St#{ fast_until := FastUntil, nudge := case {Nudge, Work} of
        {pending, false} -> spent;
        _ -> ready
    end }.

%% Everything a pass does, it does on `View': PUSD as this node computed it.
%% Replica catch-up gets `replica-budget-ms' (plus one slice per replica)
%% twice a pass: once for the root, and again for the lanes, counted from when
%% the lanes start. The chain scans in between never spend it: on 2026-11-18
%% they did, so the lanes got 25 slots a pass, and the budget was raised to
%% ten minutes, which made every pass ten minutes long, and its chain scan and
%% signatures were ten minutes old (a member mid-pass answered no
%% `root-endorse' either, until the endorser took those off the loop). A
%% replica the budget cut short keeps the loop fast
%% (`replica_cut/2'), so a far-behind one catches up over many short passes.
pass(St0 = #{ cfg := Cfg }) ->
    St = replica_budget(St0#{ replicas_behind => false }),
    case view(maps:get(<<"pusd">>, Cfg), St) of
        {ok, View, Replica} ->
            act(View, (replica_behind(maps:get(stopped, Replica, null), St))#{
                replica => Replica, root_view => View });
        {not_yet, Why} -> (replica_behind(Why, St))#{ last_error => Why,
            last_pass => os:system_time(millisecond) }
    end.

%% A fresh replica budget from now.
replica_budget(St = #{ cfg := Cfg }) ->
    St#{ replica_deadline => erlang:monotonic_time(millisecond)
        + cfg_ms(Cfg, <<"replica-budget-ms">>, 20000) }.

%% Was a replica cut short by this pass's budget, rather than stopped on a
%% slot it cannot verify or compute? Only the first should bring the next
%% pass forward: a replica that cannot advance would otherwise pass hot.
replica_cut(null, _St) -> false;
replica_cut(_Stopped, St) ->
    erlang:monotonic_time(millisecond) >= maps:get(replica_deadline, St, infinity).

act(View, St) ->
    Info = key(<<"bridgeinfo">>, View),
    case maps:get(<<"successor">>, Info, <<>>) of
        Succ when is_binary(Succ), byte_size(Succ) =:= 43 -> follow(Succ, Info, View, St);
        _ -> attest(Info, View, St)
    end.

attest(Info, View, St = #{ cfg := Cfg, me := Me }) ->
    Withdrawals = case key(<<"withdrawals">>, View) of L when is_list(L) -> L; _ -> [] end,
    LedgerDeposits = case key(<<"ledgerdeposits">>, View) of L1 when is_list(L1) -> L1; _ -> [] end,
    LedgerReceipts = case key(<<"ledgerexits">>, View) of L2 when is_list(L2) -> L2; _ -> [] end,
    MoveReceipts = case key(<<"ledgermoves">>, View) of L3 when is_list(L3) -> L3; _ -> [] end,
    Member = lists:any(fun(A) -> maps:get(<<"ao">>, A, <<>>) =:= Me end,
        maps:get(<<"attestors">>, Info, [])),
    case Member of
        false ->
            St#{ member => false, last_pass => os:system_time(millisecond) };
        true ->
            {Found, Cursors} = scan(Cfg, maps:get(cursors, St), maps:get(opts, St)),
            Ns = hb_util:int(maps:get(<<"namespace">>, Info, 0)),
            Index = length(lists:takewhile(fun(A) -> maps:get(<<"ao">>, A, <<>>) =/= Me end,
                maps:get(<<"attestors">>, Info))),
            St1 = remember(Found, St#{ cursors => Cursors, member => true, namespace => Ns,
                skipped => #{}, index => Index, committee => [], planned => [] }),
            % What was found is on disk before the cursors pass it.
            save_state(Cfg, St1),
            St2 = attest_deposits(Info, St1),
            Epoch = hb_util:int(maps:get(<<"epoch">>, Info)),
            St3 = apply_proposals(Info, St2),
            St4 = acknowledge(Withdrawals, chain_signatures(Info, Withdrawals, Epoch, St3)),
            St5 = relay_fast_ledgers(Info, LedgerDeposits, LedgerReceipts,
                MoveReceipts, Epoch, replica_budget(St4#{root_intents => root_intents(View),
                    root_certificate_info => Info})),
            St6 = committee_certificate(Epoch, St5),
            save_state(Cfg, St6),
            St7 = sweep_root_journals(found_work(Found, St, St6)),
            St7#{ last_pass => os:system_time(millisecond), last_error => null }
    end.

%% @doc New work: a chain event, or something to sign or send (a chain
%% signature, a root certificate, a relayed message) that the last member
%% pass did not have. Only this keeps the node in fast mode.
found_work(Found, Before, After) ->
    Sigs = maps:get(chain_sigs, After, #{}),
    Work = lists:usort(maps:get(planned, After, []) ++
        [{Kind, Id} || Kind <- [withdrawal, proposal], Id <- maps:keys(maps:get(Kind, Sigs, #{}))]),
    New = Found =/= [] orelse Work -- maps:get(work, Before, []) =/= [],
    After#{ work => Work, found_work => New }.

%% @doc A root publication journal lives exactly as long as a pass plans its
%% key: a key the verified root no longer yields is decided (its carrier, or
%% a peer's, landed) or no longer this node's to publish, and its journal and
%% any half-written `.tmp' are deleted. Only a complete pass (nothing
%% skipped) is the whole plan; the publication in flight keeps its own.
sweep_root_journals(St = #{ cfg := Cfg, skipped := Skipped }) when map_size(Skipped) =:= 0 ->
    Root = maps:get(<<"pusd">>, Cfg),
    InFlight = maps:keys(maps:get(root_publications, St, #{})),
    Keep = [root_journal(Cfg, Root, K) || K <- InFlight ++ maps:get(planned, St, []), is_binary(K)],
    Prefix = <<(root_journal_prefix(Cfg))/binary>>,
    Dir = filename:dirname(Prefix),
    Names = case file:list_dir(Dir) of
        {ok, L} -> [hb_util:bin(filename:join(Dir, N)) || N <- L];
        {error, _} -> []
    end,
    lists:foreach(fun(File) ->
        Journal = case binary:longest_common_suffix([File, <<".tmp">>]) of
            4 -> binary:part(File, 0, byte_size(File) - 4);
            _ -> File
        end,
        case binary:longest_common_prefix([File, Prefix]) =:= byte_size(Prefix)
                andalso not lists:member(Journal, Keep) of
            true -> ok = file:delete(File);
            false -> ok
        end
    end, Names),
    St;
sweep_root_journals(St) -> St.

root_journal_prefix(Cfg) ->
    <<(hb_util:bin(maps:get(<<"state-file">>, Cfg, <<"bridge-state.json">>)))/binary, ".root-">>.

root_journal(Cfg, Root, Key) ->
    <<(root_journal_prefix(Cfg))/binary,
        (hb_util:human_id(crypto:hash(sha256, <<Root/binary, Key/binary>>)))/binary>>.

%% Every chain that is configured, each failing on its own.
scan(Cfg, Cursors, Opts) ->
    lists:foldl(
        fun(Chain, {Acc, Cur}) ->
            case maps:get(Chain, Cfg, undefined) of
                undefined -> {Acc, Cur};
                C ->
                    % A chain that raises fails alone: the others still scan.
                    Res = try scan_chain(Chain, C, maps:get(Chain, Cur, undefined), Opts)
                          catch Class:Reason:Trace ->
                              {error, element(2, failure(Class, Reason, Trace))}
                          end,
                    case Res of
                        {ok, Events, Next} -> {Acc ++ Events, Cur#{ Chain => Next }};
                        Error -> ?event(bridge, {scan_failed, Chain, scrub(Error)}), {Acc, Cur}
                    end
            end
        end, {[], Cursors}, [<<"base">>, <<"solana">>, <<"sui">>]).

scan_chain(<<"base">>, C, Cursor, Opts) ->
    case dev_bridge_attestor_chains:base_head(C, Opts) of
        {ok, Head} -> scan_base(C, Cursor, Head, Opts);
        Error -> Error
    end;
scan_chain(<<"solana">>, C, Cursor, Opts) ->
    Until = case Cursor of undefined -> undefined; null -> undefined; S -> S end,
    dev_bridge_attestor_chains:solana_scan(C, Until, Opts);
scan_chain(<<"sui">>, C, Cursor, Opts) ->
    Cur = case Cursor of
        #{ <<"deposit">> := D, <<"released">> := R } -> #{ deposit => undef(D), released => undef(R) };
        _ -> #{}
    end,
    case dev_bridge_attestor_chains:sui_scan(C, Cur, Opts) of
        {ok, Events, #{ deposit := D2, released := R2 }} ->
            {ok, Events, #{ <<"deposit">> => null_if(D2), <<"released">> => null_if(R2) }};
        Error -> Error
    end.

%% Base is read up to `Head' in `log-range' windows, at most `log-windows' of
%% them a pass. One window a pass read 2,000 blocks per pass while Base made
%% ~3,000 in a ten-minute pass (200 ms blocks), so two members' cursors fell
%% hours behind and stayed there, and no deposit past them could be endorsed
%% (2026-11-28). A window that fails after the first ends the pass's scan at
%% the last window read; the first failing is the scan failing.
scan_base(C, Cursor, Head, Opts) ->
    scan_base_with(C, Cursor, Head,
        fun(From, To) -> dev_bridge_attestor_chains:base_scan(C, From, To, Opts) end).

scan_base_with(C, Cursor, Head, Scan) ->
    Range = hb_util:int(maps:get(<<"log-range">>, C, 2000)),
    Windows = hb_util:int(maps:get(<<"log-windows">>, C, 50)),
    scan_base_windows(C, Cursor, Head, Scan, Range, Windows, Windows, []).

scan_base_windows(_C, Cursor, _Head, _Scan, _Range, 0, _Max, Acc) ->
    {ok, Acc, Cursor};
scan_base_windows(C, Cursor, Head, Scan, Range, Left, Max, Acc) ->
    From = case Cursor of undefined -> hb_util:int(maps:get(<<"from-block">>, C, Head)); N -> N + 1 end,
    To = min(Head, From + Range - 1),
    case To < From of
        true -> {ok, Acc, Cursor};
        false ->
            case Scan(From, To) of
                {ok, Events} -> scan_base_windows(C, To, Head, Scan, Range, Left - 1, Max, Acc ++ Events);
                Error when Left =:= Max -> Error;
                _ -> {ok, Acc, Cursor}
            end
    end.

undef(null) -> undefined;
undef(X) -> X.
null_if(undefined) -> null;
null_if(X) -> X.

%% Deposits wait here until PUSD shows them minted; releases until the
%% withdrawal is no longer pending.
remember(Found, St = #{ deposits := D, releases := R }) ->
    lists:foldl(
        fun(E = #{ kind := deposit, chain := Chain, nonce := N }, S) ->
                S#{ deposits := (maps:get(deposits, S))#{ deposit_id(Chain, N) => E } };
           (E = #{ kind := released }, S) ->
                case local_withdrawal(maps:get(id, E), S) of
                    false -> S;
                    Id -> S#{ releases := (maps:get(releases, S))#{ Id => E } }
                end
        end, St#{ deposits := D, releases := R }, Found).

%% Each unminted deposit this node saw is a mint certificate it may author.
attest_deposits(Info, St = #{ deposits := Deps }) ->
    maps:fold(
        fun(Id, #{ chain := Chain, nonce := N } = E, S) ->
            case minted(Info, Chain, N) of
                true -> S#{ deposits := maps:remove(Id, maps:get(deposits, S)) };
                false ->
                    committee_plan(<<"mint:", Id/binary>>, #{
                        <<"action">> => <<"Bridge-Mint">>,
                        <<"deposit-id">> => Id, <<"chain">> => Chain,
                        <<"token">> => maps:get(token, E), <<"recipient">> => maps:get(recipient, E),
                        <<"quantity">> => hb_util:bin(maps:get(amount, E))
                    }, S)
            end
        end, St, Deps).

%% @doc Each open proposal this node's operator approved is an Attestor-Apply
%% certificate this node may author, and the only one it endorses: the person
%% decides, the node holds the key.
apply_proposals(Info, St = #{ me := Me }) ->
    lists:foldl(fun(P, S) ->
        case maps:get(<<"status">>, P, <<>>) =:= <<"open">>
                andalso maps:get(Me, maps:get(<<"approvals">>, P, #{}), false) =:= true of
            true ->
                Id = integer_to_binary(hb_util:int(maps:get(<<"id">>, P))),
                committee_plan(<<"apply:", Id/binary>>, #{ <<"action">> => <<"Attestor-Apply">>,
                    <<"proposal-id">> => Id }, S);
            false -> S
        end
    end, St, [P || P <- maps:get(<<"proposals">>, Info, []), is_map(P)]).

%% @doc The chain signatures this member serves (chain-sig), made from its
%% verified replica only: its release signature for each pending withdrawal,
%% and its signature for each chain over each applied change it was a prior
%% member for. Chain signatures are never stored on the root; a claimer or
%% set-relayer collects k of them from the members and the chain checks them.
%% A record this node cannot sign (a chain it does not run) is skipped alone.
chain_signatures(Info, Withdrawals, Epoch, St = #{ me := Me, cfg := Cfg, keys := Keys }) ->
    Namespace = hb_util:int(maps:get(<<"namespace">>, Info, 0)),
    Releases = maps:from_list([{Id, Sig} || W <- Withdrawals, is_map(W),
        maps:get(<<"status">>, W, <<>>) =:= <<"pending">>,
        Id <- [hb_util:bin(maps:get(<<"id">>, W, <<>>))],
        Sig <- [try withdrawal_signature(W, Epoch, Cfg, Keys, Namespace) catch _:_ -> skip end],
        Sig =/= skip]),
    Changes = maps:from_list([{integer_to_binary(hb_util:int(maps:get(<<"id">>, P))), Sigs}
        || P <- maps:get(<<"proposals">>, Info, []), is_map(P),
        maps:get(<<"status">>, P, <<>>) =:= <<"applied">>,
        lists:any(fun(M) -> maps:get(<<"ao">>, M, <<>>) =:= Me end, maps:get(<<"prior">>, P, [])),
        Sigs <- [proposal_signatures(P, Cfg, Keys)], map_size(Sigs) > 0]),
    Sigs = #{ withdrawal => Releases, proposal => Changes },
    St#{ chain_sigs => Sigs }.

%% @doc Hand the pass's signatures to the request side, replaced only when
%% they change. Called by the loop after each pass.
publish_chain_sigs(#{ me := Me, chain_sigs := Sigs }) ->
    case catch ets:lookup(?SERVED, chain_sigs) of
        [{chain_sigs, {Me, Sigs}}] -> ok;
        _ -> serve({chain_sigs, {Me, Sigs}})
    end;
publish_chain_sigs(_St) -> ok.

%% @doc One row of what requests read: a table only the loop writes
%% (protected), and gone with it. Only the loop calls this.
serve(Row) ->
    case ets:whereis(?SERVED) of
        undefined -> ets:new(?SERVED, [named_table, protected, set, {read_concurrency, true}]);
        _ -> ok
    end,
    true = ets:insert(?SERVED, Row).

%% @doc A request's answer from the published row: nothing is signed for it.
served_chain_sig({Kind, Id}) ->
    try ets:lookup(?SERVED, chain_sigs) of
        [{chain_sigs, {Me, Sigs}}] -> chain_sig_answer(Kind, Id, #{ me => Me, chain_sigs => Sigs });
        [] -> {error, not_found}
    catch error:badarg -> {error, not_found}
    end.

chain_sig_answer(Kind, Id, St = #{ me := Me }) ->
    case maps:find(Id, maps:get(Kind, maps:get(chain_sigs, St, #{}), #{})) of
        {ok, Sig} when Kind =:= withdrawal ->
            {ok, #{ <<"signer">> => Me, <<"withdrawal">> => Id, <<"sig">> => Sig }};
        {ok, Sigs} ->
            {ok, maps:merge(Sigs, #{ <<"signer">> => Me, <<"proposal">> => Id })};
        error -> {error, not_found}
    end.

%%% Committee certificates ------------------------------------------------------

%% @doc A committee action this node may author, in priority order. Every root
%% mutation that needs a majority is ONE inline root certificate (pusd.lua
%% Root-Execute): this member signs the operation, a strict majority endorses
%% it off-chain, one carrier lands it. There is no per-member vote to send.
committee_plan(Key, Tags, St) ->
    St#{ committee => maps:get(committee, St, []) ++ [{Key, Tags}] }.

%% @doc At most one certificate in flight per record, and every due record at
%% once. A committee action decides one record and the record keys it: the
%% plan key (with the epoch the intent states) is the journal key, so what was
%% journalled first for a record is what that record publishes until it lands,
%% and a second member's copy, or this member's replay, decides nothing at the
%% root and spends no sequence: the root runs committee certificates in any
%% order (pusd.lua Root-Execute). One that cannot be endorsed is forgotten
%% (publish_root_certificate) and the next pass plans it afresh, without
%% holding back the rest.
%%
%% One certificate in flight per member made each member publish one record
%% a pass, whatever the backlog: live cross-ledger moves settled at under one
%% a minute, 100 waiting and the oldest 39 minutes old (2026-11-29).
%%
%% Every member plans the same records, and each used to land its own carrier
%% for each: every prod mint of 2026-11-16 was carried three times (one
%% executes, two decide nothing at the root and still pay Arweave and take a
%% root slot each). One member is the record's author (`author/2'); the
%% others publish it only once it has stayed open in their own view for a
%% resend window, so a member that is down delays a record, never loses it.
committee_certificate(Epoch, St0 = #{ cfg := Cfg, sent := Sent }) ->
    Now = os:system_time(millisecond),
    Key = fun(Plan) -> <<"root-cert:", (integer_to_binary(Epoch))/binary, ":", Plan/binary>> end,
    St1 = lists:foldl(fun({Plan, _}, S) -> planned(Key(Plan), S) end, St0,
        maps:get(committee, St0, [])),
    Since = maps:from_list([{K, maps:get(K, maps:get(open_since, St1, #{}), Now)}
        || {Plan, _} <- maps:get(committee, St1, []), K <- [Key(Plan)]]),
    St = St1#{ open_since => Since },
    Due = [P || P = {Plan, Tags} <- maps:get(committee, St, []),
        Now - maps:get(Key(Plan), Sent, 0) >= repost_ms(Cfg),
        author(Key(Plan), Tags, St) orelse Now - maps:get(Key(Plan), Since) >= resend_ms(Cfg)],
    lists:foldl(fun({Plan, Tags}, S) -> start_root_publication(Key(Plan), Tags, S) end, St, Due).

%% @doc Is this member the author of the record `Key' names? One member per
%% record, the same on every member: the key's hash over the members who can
%% author it, in the set's order. Every member plans a deposit, a release or
%% a lane decision from its own view, so any of them can; only a member whose
%% operator approved a proposal plans its Attestor-Apply. Drawn over all the
%% members, the author of an apply was the one member who could not author
%% it as often as not, and the decision waited out another member's takeover
%% window (30 min on an Arweave root; it is one of the 2026-11-29 waits).
author(Key, Tags, St = #{ me := Me, root_certificate_info := Info }) ->
    case authors(Tags, Info) of
        [] -> author(Key, St);
        Authors -> lists:nth(erlang:phash2(Key, length(Authors)) + 1, Authors) =:= Me
    end;
author(Key, _Tags, St) -> author(Key, St).

author(Key, #{ index := Index, root_certificate_info := Info }) ->
    erlang:phash2(Key, max(1, length(maps:get(<<"attestors">>, Info, [])))) =:= Index;
author(_, _) -> true.

%% The members, in the set's order, who plan the decision `Tags' names.
authors(#{ <<"action">> := <<"Attestor-Apply">>, <<"proposal-id">> := Id }, Info) ->
    case [P || P <- maps:get(<<"proposals">>, Info, []), is_map(P),
            (catch integer_to_binary(hb_util:int(maps:get(<<"id">>, P)))) =:= Id] of
        [P] ->
            Approvals = maps:get(<<"approvals">>, P, #{}),
            [Ao || M <- maps:get(<<"attestors">>, Info, []), Ao <- [maps:get(<<"ao">>, M, <<>>)],
                maps:get(Ao, Approvals, false) =:= true];
        _ -> []
    end;
authors(_Tags, Info) -> [maps:get(<<"ao">>, M, <<>>) || M <- maps:get(<<"attestors">>, Info, [])].

committee_action(A) ->
    lists:member(A, [<<"Bridge-Mint">>, <<"Ledger-Exit">>, <<"Ledger-Move-Root">>,
        <<"Bridge-Released">>, <<"Ledger-Credited">>, <<"Attestor-Apply">>]).

acknowledge(Withdrawals, St = #{ releases := Rel }) ->
    Pending = maps:from_list([{maps:get(<<"id">>, W), true} || W <- Withdrawals,
        maps:get(<<"status">>, W, <<>>) =:= <<"pending">>]),
    maps:fold(
        fun(Id, E, S) ->
            case maps:is_key(Id, Pending) of
                false -> S#{ releases := maps:remove(Id, maps:get(releases, S)) };
                true ->
                    % A release certificate names the destination transaction
                    % this node saw; without one there is nothing to certify.
                    case hb_util:bin(maps:get(tx, E, <<>>)) of
                        <<>> -> S;
                        Tx -> committee_plan(<<"released:", Id/binary>>, #{
                            <<"action">> => <<"Bridge-Released">>, <<"withdrawal-id">> => Id,
                            <<"dest-tx">> => Tx }, S)
                    end
            end
        end, St, Rel).

%%% Fast ledgers --------------------------------------------------------------

credit_processed(Info, CreditId) ->
    Credit = maps:get(<<"credit">>, Info, #{}),
    Floor = hb_util:int(maps:get(<<"floor">>, Credit, 0)),
    N = hb_util:int(CreditId),
    N =< Floor orelse lists:member(N,
        [hb_util:int(X) || X <- maps:get(<<"above">>, Credit, [])]).

credit_plans(Root, Ledger, LaneInfo, Deposits) ->
    lists:filtermap(
        fun(D) ->
            case {maps:get(<<"ledger">>, D, <<>>), maps:get(<<"status">>, D, <<>>)} of
                {Ledger, <<"ready">>} ->
                    DepositId = maps:get(<<"id">>, D),
                    CreditId = maps:get(<<"creditId">>, D),
                    case credit_processed(LaneInfo, CreditId) of
                        true ->
                            {true, {root,
                                <<"lane-credited:", DepositId/binary>>,
                                #{ <<"action">> => <<"Ledger-Credited">>,
                                   <<"depositid">> => DepositId }}};
                        false ->
                            {true, {lane,
                                <<"lane-credit:", Ledger/binary, ":", CreditId/binary>>,
                                #{ <<"action">> => <<"Ledger-Credit">>, <<"root">> => Root,
                                   <<"depositid">> => DepositId, <<"creditid">> => CreditId,
                                   <<"account">> => maps:get(<<"account">>, D),
                                   <<"quantity">> => maps:get(<<"quantity">>, D) }}}
                    end;
                _ -> false
            end
        end,
        Deposits
    ).

exit_receipts(Receipts) ->
    maps:from_list([
        {maps:get(<<"key">>, R), R}
    || R <- Receipts, is_map(R), maps:is_key(<<"key">>, R)
    ]).

exit_plans(Ledger, LaneExits, Receipts) ->
    ReceiptMap = exit_receipts(Receipts),
    lists:filtermap(
        fun(E) ->
            case maps:get(<<"status">>, E, <<>>) of
                <<"pending">> ->
                    ExitId = maps:get(<<"id">>, E),
                    Key = <<Ledger/binary, "|", ExitId/binary>>,
                    case maps:find(Key, ReceiptMap) of
                        error ->
                            {true, {root,
                                <<"lane-exit:", Key/binary>>,
                                #{ <<"action">> => <<"Ledger-Exit">>, <<"ledger">> => Ledger,
                                   <<"exit-id">> => ExitId, <<"account">> => maps:get(<<"account">>, E),
                                   <<"chain">> => maps:get(<<"chain">>, E),
                                   <<"token">> => maps:get(<<"token">>, E),
                                   <<"recipient">> => maps:get(<<"to">>, E),
                                   <<"quantity">> => maps:get(<<"quantity">>, E) }}};
                        {ok, R} ->
                            Status = maps:get(<<"status">>, R),
                            Extra = case Status of
                                <<"accepted">> -> #{ <<"withdrawalid">> => maps:get(<<"withdrawalId">>, R) };
                                <<"rejected">> -> #{ <<"error">> => maps:get(<<"error">>, R) }
                            end,
                            {true, {lane,
                                <<"lane-result:", Key/binary, ":", Status/binary>>,
                                maps:merge(#{ <<"action">> => <<"Ledger-Exit-Result">>,
                                    <<"exitid">> => ExitId, <<"status">> => Status }, Extra)}}
                    end;
                _ -> false
            end
        end,
        LaneExits
    ).

move_receipts(Receipts) ->
    maps:from_list([
        {maps:get(<<"key">>, R), R}
    || R <- Receipts, is_map(R), maps:is_key(<<"key">>, R)
    ]).

%% @doc Root certificates for pending locks whose exact source and destination
%% are both in this node's registered/configured ledger intersection. The
%% certificate carries the epoch.
%%
%% Only the oldest `?MOVE_PLAN_LIMIT' per lane, each with the lane's lock time
%% (`move-at') so the root can expire it. Every move is its own Arweave
%% carrier, all of a pass's in flight together; planning all of them (2,641 on L1,
%% 2026-11-16) scattered carriers across the whole backlog, held the root's
%% move watermark still and sent ids past its 1,000-id window, which the root
%% refuses without a receipt. Every member plans the same oldest set from its
%% own replica, so endorsements still match.
move_root_plans(_Epoch, Ledger, LaneMoves, Receipts, Allowed) ->
    ReceiptMap = move_receipts(Receipts),
    Due = lists:filtermap(
        fun(M) ->
            MoveId = maps:get(<<"id">>, M, <<>>),
            Destination = maps:get(<<"destination">>, M, <<>>),
            Account = maps:get(<<"account">>, M, <<>>),
            Quantity = maps:get(<<"quantity">>, M, <<>>),
            Eligible = is_binary(MoveId) andalso MoveId =/= <<>>
                andalso decimal(MoveId)
                andalso is_binary(Destination) andalso is_binary(Account)
                andalso is_binary(Quantity)
                andalso maps:get(<<"status">>, M, <<>>) =:= <<"pending">>
                andalso maps:get(<<"source">>, M, <<>>) =:= Ledger
                andalso maps:is_key(Destination, Allowed),
            case Eligible of
                false -> false;
                true ->
                    Key = <<Ledger/binary, "|", MoveId/binary>>,
                    case maps:is_key(Key, ReceiptMap) of
                        true -> false;
                        false ->
                            Tags = #{ <<"action">> => <<"Ledger-Move-Root">>,
                                   <<"source">> => Ledger,
                                   <<"destination">> => Destination,
                                   <<"move-id">> => MoveId,
                                   <<"account">> => Account,
                                   <<"quantity">> => Quantity },
                            {true, {binary_to_integer(MoveId), {root,
                                <<"ledger-move-root:", Key/binary>>,
                                case maps:get(<<"at">>, M, undefined) of
                                    At when is_integer(At), At > 0 ->
                                        Tags#{ <<"move-at">> => integer_to_binary(At) };
                                    _ -> Tags
                                end}}}
                    end
            end
        end,
        [M || M <- LaneMoves, is_map(M)]
    ),
    [Plan || {_, Plan} <- lists:sublist(lists:keysort(1, Due), ?MOVE_PLAN_LIMIT)].

decimal(Bin) -> re:run(Bin, <<"^[0-9]{1,18}$">>, [{capture, none}]) =:= match.

%% @doc A durable root receipt drives both destinations independently. This
%% remains retryable after the source lane has finalized and stopped publishing
%% a pending move.
move_receipt_plans(Root, Receipts, Allowed) ->
    lists:append([
        move_receipt_plan(Root, R, Allowed)
    || R <- Receipts, is_map(R)
    ]).

move_receipt_plan(Root, R, Allowed) ->
    Source = maps:get(<<"source">>, R, <<>>),
    Destination = maps:get(<<"destination">>, R, <<>>),
    MoveId = maps:get(<<"moveId">>, R, <<>>),
    Account = maps:get(<<"account">>, R, <<>>),
    Quantity = maps:get(<<"quantity">>, R, <<>>),
    Status = maps:get(<<"status">>, R, <<>>),
    Epoch = maps:get(<<"epoch">>, R, undefined),
    EpochText = try integer_to_binary(hb_util:int(Epoch)) catch _:_ -> undefined end,
    Error = maps:get(<<"error">>, R, <<>>),
    Eligible = maps:get(<<"root">>, R, <<>>) =:= Root
        andalso is_binary(Source) andalso is_binary(Destination)
        andalso is_binary(MoveId) andalso MoveId =/= <<>>
        andalso is_binary(Account) andalso is_binary(Quantity)
        andalso maps:is_key(Source, Allowed)
        andalso (Destination =:= Root orelse maps:is_key(Destination, Allowed))
        andalso (Status =:= <<"accepted">> orelse Status =:= <<"rejected">>)
        andalso is_binary(EpochText)
        andalso (Status =/= <<"rejected">> orelse
            (is_binary(Error) andalso Error =/= <<>>)),
    case Eligible of
        false -> [];
        true ->
            Common = #{ <<"root">> => Root, <<"source">> => Source,
                <<"destination">> => Destination, <<"moveid">> => MoveId,
                <<"account">> => Account, <<"quantity">> => Quantity,
                <<"status">> => Status,
                <<"attestorepoch">> => EpochText },
            ResultExtra = case Status of
                <<"rejected">> -> #{ <<"error">> => Error };
                <<"accepted">> -> #{}
            end,
            Result = {{lane, Source},
                <<"ledger-move-result:", Source/binary, ":", MoveId/binary,
                  ":", Status/binary>>,
                maps:merge(Common#{ <<"action">> => <<"Ledger-Move-Result">> },
                    ResultExtra)},
            case Status of
                _ when Destination =:= Root -> [Result];
                <<"rejected">> -> [Result];
                <<"accepted">> ->
                    case maps:get(<<"creditId">>, R, undefined) of
                        CreditId when is_binary(CreditId), CreditId =/= <<>> ->
                            Credit = {{lane, Destination},
                                <<"ledger-move-credit:", Destination/binary, ":",
                                  CreditId/binary>>,
                                Common#{ <<"action">> => <<"Ledger-Move-Credit">>,
                                    <<"creditid">> => CreditId }},
                            [Credit, Result];
                        _ -> []
                    end
            end
    end.

%% @doc Only a lane's registered authority signs its relinquishment. Other
%% committee members approve the resulting canonical-root intent, not a claim
%% read from an untrusted lane's HTTP state. One certificate releases as many
%% pending exits, lowest id first, as its carrier holds. The key names the
%% sequence, not the batch: the first batch journalled for a sequence is the
%% one published, so exits arriving meanwhile wait for the next sequence
%% instead of minting a competing carrier.
root_release_plans(Root, Ledger, Registry, Moves, Receipts, Epoch, Committee, Rows, Me) ->
    Row = case Rows of RowsMap when is_map(RowsMap) -> maps:get(Ledger, RowsMap, #{}); _ -> #{} end,
    Busy = maps:get(<<"status">>, Row, <<>>) =:= <<"pending">>
        andalso maps:get(<<"epoch">>, Row, -1) =:= Epoch,
    case maps:get(<<"scheduler">>, Registry, undefined) =:= Me andalso not Busy of
        false -> [];
        true ->
            Settled = move_receipts(Receipts),
            Pending = [M || M <- Moves, is_map(M),
                maps:get(<<"status">>, M, <<>>) =:= <<"pending">>,
                maps:get(<<"root">>, M, <<>>) =:= Root,
                maps:get(<<"source">>, M, <<>>) =:= Ledger,
                maps:get(<<"destination">>, M, <<>>) =:= Root,
                is_binary(maps:get(<<"id">>, M, undefined)),
                not maps:is_key(<<Ledger/binary, "|", (maps:get(<<"id">>, M))/binary>>, Settled)],
            case lists:sort(fun(A, B) ->
                    hb_util:int(maps:get(<<"id">>, A)) =< hb_util:int(maps:get(<<"id">>, B))
                end, Pending) of
                [] -> [];
                Sorted ->
                    Sequence = integer_to_binary(hb_util:int(maps:get(<<"sequence">>, Row, 0)) + 1),
                    EpochText = integer_to_binary(Epoch),
                    Operation = #{<<"action">> => <<"Ledger-Release">>, <<"ledger">> => Ledger,
                        <<"attestor-epoch">> => EpochText, <<"root-sequence">> => Sequence},
                    Batch = release_batch(Sorted, Operation, root_operation_budget(Committee), []),
                    [{root, <<"root-release:", Ledger/binary, ":", EpochText/binary, ":",
                            Sequence/binary>>, #{
                        <<"action">> => <<"Ledger-Release">>, <<"ledger">> => Ledger,
                        <<"moves">> => Batch, <<"rootsequence">> => Sequence}}]
            end
    end.

%% @doc Bytes left for `Root-Operation' in a carrier. Arweave allows 2,048
%% bytes of tag names and values; the rest of a carrier is 1,234 fixed bytes
%% (protocol tags, intent id, the 1,024-byte RSA authorization) plus one
%% 66-byte endorsement per member of a strict majority.
root_operation_budget(Committee) ->
    2048 - 1234 - 66 * (Committee div 2 + 1).

%% @doc The longest prefix of the pending exits whose operation fits the
%% budget. The first exit always goes, so an oversized one fails visibly at
%% assembly instead of silently never being released.
release_batch([Move | Rest], Operation, Budget, Entries) ->
    Next = [<<(maps:get(<<"id">>, Move))/binary, ":", (maps:get(<<"account">>, Move))/binary,
        ":", (maps:get(<<"quantity">>, Move))/binary>> | Entries],
    Fits = byte_size(hb_json:encode(Operation#{<<"moves">> => join_moves(Next)})) =< Budget,
    case Fits orelse Entries =:= [] of
        true -> release_batch(Rest, Operation, Budget, Next);
        false -> join_moves(Entries)
    end;
release_batch([], _Operation, _Budget, Entries) -> join_moves(Entries).

join_moves(Reversed) -> iolist_to_binary(lists:join(<<",">>, lists:reverse(Reversed))).

%% @doc One publisher per record, off the loop, leaves the loop free to endorse
%% requests from its own workers and from peers. Only a successful POST starts the resend
%% delay; the canonical root receipt, not that POST, settles the source move.
%%
%% Nothing is published from a root view that is not at the root's head. A
%% view behind it still holds records the root has decided: this member's own
%% endorsement is refused (`endorse/2') and a journalled carrier would be
%% POSTed again, long after it landed. Behind by an hour, every member
%% kept re-planning three mints that had landed, and every publication status
%% read "publication failed; retained for retry" (2026-11-16).
start_root_publication(Key, Tags, St0 = #{cfg := Cfg, sent := Sent}) ->
    St = planned(Key, St0),
    case maps:is_key(Key, maps:get(root_publications, St, #{})) orelse not at_head(St) orelse
            os:system_time(millisecond) - maps:get(Key, Sent, 0) < repost_ms(Cfg) of
        true -> St;
        false ->
            Parent = self(),
            {Pid, Ref} = spawn_monitor(fun() ->
                watch_root_publisher_parent(Parent),
                Result = try publish_root_certificate(Key, Tags, St)
                    catch
                        error:{not_endorsed, _} -> {error, not_endorsed};
                        Class:Reason ->
                            ?event(bridge, {root_publication_crashed, Key,
                                element(2, failure(Class, Reason, []))}),
                            {error, root_publication_failed}
                end,
                Parent ! {root_publication_done, self(), Result}
            end),
            St#{root_publications => (maps:get(root_publications, St, #{}))#{Key => {Pid, Ref}}}
    end.

%% The record a publisher worker is publishing, and its monitor.
in_flight(Pid, St) ->
    case [{K, M} || {K, {P, M}} <- maps:to_list(maps:get(root_publications, St, #{})), P =:= Pid] of
        [Found] -> Found;
        [] -> none
    end.

landed_publication(Key, St) ->
    St#{root_publications => maps:remove(Key, maps:get(root_publications, St, #{}))}.

%% Is the root view this pass acts on at the root's head?
at_head(St) -> maps:get(stopped, maps:get(replica, St, #{}), null) =:= null.

%% What the status says of a failed publication: a fixed text, never a
%% response body.
publication_error({error, not_endorsed}) ->
    <<"Root certificate not endorsed by a majority yet; planned again next pass">>;
publication_error({error, #{ <<"status">> := Status }}) when is_integer(Status) ->
    <<"Arweave refused the root certificate carrier (status ",
        (integer_to_binary(Status))/binary, "); retained for retry">>;
publication_error(_) ->
    <<"Root certificate publication failed; retained for retry">>.

%% @doc Stop the worker when its attestor stops without linking worker failures
%% back into the attestor. The watcher exits when the worker exits, including a
%% normal completion, so it retains no process or monitor after the job ends.
watch_root_publisher_parent(Parent) ->
    Worker = self(),
    spawn_link(fun() ->
        ParentRef = erlang:monitor(process, Parent),
        WorkerRef = erlang:monitor(process, Worker),
        receive
            {'DOWN', ParentRef, process, Parent, _} -> exit(shutdown);
            {'DOWN', WorkerRef, process, Worker, _} -> ok
        end
    end).

%% @doc Persist public signed artifacts before collection and publication.
%% Each retry reads the same carrier, including its fee, anchor and signature.
publish_root_certificate(Key, Tags, St = #{cfg := Cfg, opts := Opts, me := Me,
        root_certificate_info := Info}) ->
    Root = maps:get(<<"pusd">>, Cfg),
    Epoch = hb_util:int(maps:get(<<"epoch">>, Info)),
    Sequence = case maps:find(<<"rootsequence">>, Tags) of
        {ok, Seq} -> #{<<"root-sequence">> => Seq};
        error -> #{}
    end,
    Payload = (maps:merge(maps:remove(<<"rootsequence">>, Tags), Sequence))#{<<"target">> => Root,
        <<"author">> => Me, <<"certificate-version">> => <<"pusd-root/v1">>,
        <<"attestor-epoch">> => integer_to_binary(Epoch)},
    File = root_journal(Cfg, Root, Key),
    % The key names the root sequence, not the batch: what was journalled
    % first for it is what this sequence publishes, whatever a later pass plans.
    Saved = case file:read_file(File) of
        {ok, Bin} -> binary_to_term(Bin, [safe]);
        {error, enoent} ->
            Intent = hb_message:commit(Payload, Opts, <<"ans104@1.0">>),
            Initial = #{payload => Payload, intent => Intent},
            save_root_publication(File, Initial),
            Initial;
        {error, Reason} -> error({root_journal_unreadable, Reason})
    end,
    Carrier = case maps:find(carrier, Saved) of
        {ok, Transaction} -> Transaction;
        error ->
            Members = maps:get(<<"attestors">>, Info),
            Intent0 = maps:get(intent, Saved),
            TagRows = case collect_root_carrier(Root, Epoch, Members, Intent0, St) of
                {ok, #{<<"tags">> := Rows}} -> Rows;
                NotEndorsed ->
                    % Nothing was signed for L1: forget the intent, so the
                    % next pass plans this sequence afresh (fail closed).
                    _ = file:delete(File),
                    error({not_endorsed, NotEndorsed})
            end,
            {ok, Price} = hb_ao:resolve(#{<<"device">> => <<"arweave@2.9">>},
                #{<<"path">> => <<"/price">>, <<"size">> => 0}, Opts),
            {ok, Anchor} = hb_ao:resolve(#{<<"device">> => <<"arweave@2.9">>},
                #{<<"path">> => <<"/tx_anchor">>}, Opts),
            Unsigned = ar_tx:normalize(#tx{format = 2, data = <<>>, data_size = 0,
                anchor = Anchor, reward = hb_util:int(Price),
                tags = [{maps:get(<<"name">>, T), maps:get(<<"value">>, T)}
                    || T <- hb_util:message_to_ordered_list(TagRows)]}),
            Signed = ar_tx:normalize(ar_tx:sign(Unsigned,
                hb_opts:get(priv_wallet, no_viable_wallet, Opts))),
            save_root_publication(File, Saved#{carrier => Signed}),
            Signed
    end,
    Message = hb_message:convert(Carrier, <<"structured@1.0">>, <<"tx@1.0">>, Opts),
    hb_ao:resolve(#{<<"device">> => <<"arweave@2.9">>},
        Message#{<<"path">> => <<"tx">>, <<"method">> => <<"POST">>}, Opts).

%% @doc Flush the signed bytes before atomically replacing the public journal.
save_root_publication(File, State) ->
    ok = filelib:ensure_dir(File),
    Tmp = <<File/binary, ".tmp">>,
    ok = file:write_file(Tmp, term_to_binary(State), [raw, binary, sync]),
    ok = file:rename(Tmp, File).

%% @doc Request proofs concurrently. Location records are routing hints only:
%% the assembler checks every proof against the verified membership snapshot.
collect_root_carrier(Root, Epoch, Members, Intent, St = #{opts := Opts}) ->
    Parent = self(),
    Ref = make_ref(),
    Workers = [spawn(fun() ->
        Proof = try request_root_proof(Member, Intent, St) catch _:_ -> #{} end,
        Parent ! {Ref, Proof}
    end) || Member <- Members],
    Request = #{<<"path">> => <<"assemble">>, <<"root">> => Root, <<"epoch">> => Epoch,
        <<"committee">> => Members, <<"intent">> => Intent},
    try collect_root_proofs(Ref, length(Workers), [], Request,
            erlang:monotonic_time(millisecond) + 65000, Opts)
    after lists:foreach(fun(Pid) -> exit(Pid, kill) end, Workers)
    end.

%% @doc Stop as soon as the same root verifier accepts a majority certificate.
collect_root_proofs(_Ref, 0, _Proofs, _Request, _Deadline, _Opts) -> {error, no_majority};
collect_root_proofs(Ref, Pending, Proofs, Request, Deadline, Opts) ->
    receive
        {Ref, Proof} ->
            Next = [Proof | Proofs],
            case hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
                    Request#{<<"proofs">> => Next}, Opts) of
                {ok, _} = Ready -> Ready;
                _ -> collect_root_proofs(Ref, Pending - 1, Next, Request, Deadline, Opts)
            end
    after max(0, Deadline - erlang:monotonic_time(millisecond)) -> {error, endorsement_timeout}
    end.

%% @doc Local requests traverse the same verified-state policy as remote ones.
request_root_proof(#{<<"ao">> := Me}, Intent, #{me := Me}) ->
    {ok, Proof} = call({root_endorse, Intent}),
    Proof;
request_root_proof(#{<<"ao">> := Address}, Intent, #{opts := Opts}) ->
    {ok, Location} = hb_ao:resolve(#{<<"device">> => <<"location@1.0">>},
        #{<<"path">> => Address, <<"variant">> => <<"ao.N.1">>}, Opts),
    Node = hb_ao:get(<<"url">>, Location, Opts),
    fetch_root_proof(Node, Intent, Opts).

%% @doc Send the exact signed intent using HyperBEAM's ANS-104 HTTP codec.
fetch_root_proof(Node, Intent, Opts) ->
    {ok, Response} = hb_http:post(Node, <<"/~bridge-attestor@1.0/root-endorse">>,
        Intent#{<<"accept">> => <<"application/json">>},
        Opts#{<<"http-codec">> => <<"ans104@1.0">>}),
    Result = case maps:get(<<"body">>, Response, Response) of
        Bin when is_binary(Bin) -> hb_json:decode(Bin);
        Map -> Map
    end,
    maps:with([<<"signer">>, <<"intent-id">>, <<"signature">>], Result).

fast_ledger_node(Spec, Cfg) when is_binary(Spec) -> Spec;
fast_ledger_node(Spec, Cfg) when is_map(Spec) ->
    maps:get(<<"node">>, Spec, maps:get(<<"scheduler-url">>, Cfg));
fast_ledger_node(_, Cfg) -> maps:get(<<"scheduler-url">>, Cfg).

relay_fast_ledgers(Info, Deposits, Receipts, MoveReceipts, Epoch,
        St = #{ cfg := Cfg }) ->
    Root = maps:get(<<"pusd">>, Cfg),
    Allowed = fast_ledgers(maps:get(<<"ledgers">>, Info, #{}),
        maps:get(<<"fast-ledgers">>, Cfg, #{})),
    {Live, St0} = live_ledgers(Allowed, St),
    St1 = dispatch_move_plans(
        [P || P <- move_receipt_plans(Root, MoveReceipts, Allowed), lane_live(P, Live)],
        St0#{ fast_ledgers => Allowed }
    ),
    maps:fold(
        fun(Ledger, Spec, S) ->
                    guard(<<"ledger:", Ledger/binary>>, S, fun() ->
                        Node = fast_ledger_node(Spec, Cfg),
                        Needed = lane_needed(Ledger, Deposits,
                            lane_hint(Ledger, Node, maps:get(opts, S))),
                        case Needed andalso lane_view(Ledger, Node, S) of
                            false -> S;
                            {ok, LaneView, Replica} ->
                                LaneInfo = key(<<"laneinfo">>, LaneView),
                                LaneExits = case key(<<"laneexits">>, LaneView) of
                                    L when is_list(L) -> L;
                                    _ -> []
                                end,
                                LaneMoves = case key(<<"lanemoves">>, LaneView) of
                                    L2 when is_list(L2) -> L2;
                                    _ -> []
                                end,
                                Plans = credit_plans(Root, Ledger, LaneInfo, Deposits)
                                    ++ exit_plans(Ledger, LaneExits, Receipts),
                                S2 = lists:foldl(
                                    fun({root, RetryKey, Tags = #{<<"action">> := A}}, Acc) ->
                                            case committee_action(A) of
                                                true -> committee_plan(RetryKey, Tags, Acc);
                                                false -> guard(RetryKey, Acc, fun() ->
                                                    once(RetryKey, Acc, fun() -> send(Tags, Acc) end) end)
                                            end;
                                       ({lane, RetryKey, Tags}, Acc) ->
                                        guard(RetryKey, Acc, fun() ->
                                            once(RetryKey, Acc, ?RESEND_MS, fun() ->
                                                send_lane(Ledger, Node, Tags, Acc)
                                            end)
                                        end)
                                    end,
                                    replica_behind(maps:get(stopped, Replica, null), S),
                                    Plans
                                ),
                                dispatch_move_plans(
                                    move_root_plans(Epoch, Ledger, LaneMoves,
                                        MoveReceipts, Allowed)
                                    ++ root_release_plans(Root, Ledger,
                                        maps:get(Ledger, maps:get(<<"ledgers">>, Info, #{}), #{}),
                                        LaneMoves, MoveReceipts, Epoch,
                                        length(maps:get(<<"attestors">>, Info)),
                                        maps:get(root_intents, St, #{}), maps:get(me, St)), S2
                                );
                            {not_yet, Why} ->
                                (replica_behind(Why, S))#{ skipped := (maps:get(skipped, S))#{
                                    <<"ledger:", Ledger/binary>> => Why
                                } }
                        end
                    end)
        end,
        St1,
        Live
    ).

%% @doc The ledgers whose process this node can read, one read each: only
%% they are replicated or sent to this pass. A ledger the root still lists
%% but whose process is gone (an old lane after a wipe) is one skipped item,
%% `ledger:<id>'. Every record naming it used to be tried and skipped alone:
%% 216 move receipts of the old L2 QuaMw, each a send its node answered after
%% a cold read, made every pass of the 2026-11-29 handover minutes long.
%%
%% A ledger whose process could not be read is read again after 5 s, then
%% after twice the last wait, up to `ledger-retry-ms' (10 min): the read of a
%% process that is gone ends in a cold-tier timeout (rng, 2026-11-29:
%% `cold_arweave_read_failed QuaMw.. timeout'), and two such ledgers cost
%% every pass two timeouts. A flat 10 min parked a LIVE lane whose first read
%% after a restart failed once: that member planned none of its moves, and
%% each waited out a peer's takeover (local e2e, 2026-11-29).
live_ledgers(Allowed, St = #{ cfg := Cfg, opts := Opts }) ->
    Now = erlang:monotonic_time(millisecond),
    Retry = cfg_ms(Cfg, <<"ledger-retry-ms">>, ?LEDGER_RETRY_MS),
    Unread = maps:get(unread_ledgers, St, #{}),
    Skip = fun(Ledger, S) -> S#{ skipped := (maps:get(skipped, S))#{
        <<"ledger:", Ledger/binary>> => <<"its process cannot be read">> } } end,
    {Live, St1, Unread1} = maps:fold(fun(Ledger, Spec, {L, S, U}) ->
        {At, Delay} = maps:get(Ledger, U, {Now, 0}),
        case At > Now of
            true -> {L, Skip(Ledger, S), U};
            false ->
                case catch lib_bridge_replica:spawned(Ledger, fast_ledger_node(Spec, Cfg), Opts) of
                    Proc when is_map(Proc) -> {L#{ Ledger => Spec }, S, maps:remove(Ledger, U)};
                    _ ->
                        Next = min(Retry, max(?LEDGER_FIRST_RETRY_MS, 2 * Delay)),
                        {L, Skip(Ledger, S), U#{ Ledger => {Now + Next, Next} }}
                end
        end
    end, {#{}, St, Unread}, Allowed),
    {Live, St1#{ unread_ledgers => maps:with(maps:keys(Allowed), Unread1) }}.

%% A plan sends to a lane only if that lane is live.
lane_live({{lane, Ledger}, _, _}, Live) -> maps:is_key(Ledger, Live);
lane_live(_, _Live) -> true.

%% Note a replica the budget cut short (`replica_cut/2').
replica_behind(Stopped, St) ->
    St#{ replicas_behind => maps:get(replicas_behind, St, false) orelse replica_cut(Stopped, St) }.

%% @doc Is lane `Ledger' to be replicated this pass? Only while the root needs
%% its evidence (HYPERTOKEN_V2.md): a deposit the verified root holds ready
%% for it (enter), or an exit or a rebalancing move its own published rows
%% show pending (exit, move, and the result still to be relayed back). A peer
%% transfer between ledgers never needs one. The rows are read only as this
%% hint: everything planned or endorsed still comes from the verified replica,
%% so a node that hides work only delays its own lane, and a lane whose rows
%% cannot be read is replicated.
lane_needed(Ledger, Deposits, Hint) ->
    lists:any(fun(D) ->
            is_map(D) andalso maps:get(<<"ledger">>, D, <<>>) =:= Ledger
                andalso maps:get(<<"status">>, D, <<>>) =:= <<"ready">>
        end, Deposits)
        orelse case Hint of
            {ok, Rows} -> lists:any(fun(R) ->
                    is_map(R) andalso maps:get(<<"status">>, R, <<>>) =:= <<"pending">>
                end, Rows);
            _ -> true
        end.

%% @doc The lane's published exit and move rows, as its node serves them:
%% `{ok, Rows}' or `{error, _}'. An HTML body at 200 is a key the node does
%% not have, and so unreadable.
lane_hint(Ledger, Node, Opts) ->
    try
        {ok, lists:append([lane_rows(Node, Ledger, K, Opts)
            || K <- [<<"laneexits">>, <<"lanemoves">>]])}
    catch _:_ -> {error, unreadable}
    end.

lane_rows(Node, Ledger, Key, Opts) ->
    {ok, Res} = hb_http:get(Node, #{
        <<"path">> => <<"/", Ledger/binary, "~process@1.0/now/", Key/binary>>,
        <<"accept">> => <<"application/json">> }, Opts),
    Body = case Res of
        #{ <<"body">> := B } -> B;
        B when is_binary(B) -> B
    end,
    lane_rows_value(hb_json:decode(Body)).

%% A published key is JSON text, which a node may serve as a JSON string.
lane_rows_value(L) when is_list(L) -> L;
lane_rows_value(B) when is_binary(B) -> lane_rows_value(hb_json:decode(B)).

%% @doc The configured fast ledgers that the root registered, keyed by the
%% root's own spelling of each id. A node's config keys arrive lowercased
%% (HTTP-normalised), but a process id is case-sensitive: matching them
%% exactly found no ledger at all, so no root credit ever reached a lane.
fast_ledgers(Registered, Configured) ->
    ByLower = maps:fold(
        fun(K, Spec, Acc) -> Acc#{ hb_util:to_lower(K) => Spec } end,
        #{},
        Configured
    ),
    maps:fold(
        fun(Ledger, _, Acc) ->
            case maps:find(hb_util:to_lower(Ledger), ByLower) of
                {ok, Spec} -> Acc#{ Ledger => Spec };
                error -> Acc
            end
        end,
        #{},
        Registered
    ).

dispatch_move_plans(Plans, St = #{ cfg := Cfg }) ->
    Configured = maps:get(fast_ledgers, St, #{}),
    lists:foldl(
        fun({root, RetryKey, Tags = #{<<"action">> := <<"Ledger-Release">>}}, Acc) ->
            start_root_publication(RetryKey, Tags, Acc);
        ({root, RetryKey, Tags = #{<<"action">> := <<"Ledger-Move-Root">>}}, Acc) ->
            committee_plan(RetryKey, Tags, Acc);
        ({Target, RetryKey, Tags}, Acc) ->
            guard(RetryKey, Acc, fun() ->
                once(RetryKey, Acc, case Target of root -> resend_ms(Cfg); _ -> ?RESEND_MS end, fun() ->
                    case Target of
                        root -> send(Tags, Acc);
                        {lane, Ledger} ->
                            Spec = maps:get(Ledger, Configured),
                            send_lane(Ledger, fast_ledger_node(Spec, Cfg), Tags, Acc)
                    end
                end)
            end)
        end,
        St,
        Plans
    ).

%% One withdrawal or proposal PUSD published that this node cannot sign (a
%% malformed address, a chain it does not run) is skipped and shown in
%% `status', instead of failing every pass and halting the rest.
guard(Key, St, Fun) ->
    try Fun()
    catch C:R:T ->
        {Why, Log} = failure(C, R, T),
        ?event(bridge, {skipped, Key, Log}),
        St#{ skipped := (maps:get(skipped, St))#{ Key => Why } }
    end.

item_id(#{ <<"id">> := Id }) when is_binary(Id) -> Id;
item_id(#{ <<"id">> := Id }) when is_integer(Id) -> integer_to_binary(Id);
item_id(_) -> <<"?">>.

%% What this pass wants sent, whether or not it is due: the pass's work, and
%% (for root certificates) the journals it keeps.
planned(Key, St) -> St#{ planned => [Key | maps:get(planned, St, [])] }.

%% Send at most once per resend window per key: PUSD is idempotent, but
%% every message is a slot. A message to the root waits the root's window
%% (`resend_ms/1'); one to a lane, scheduled by its own node, the minute a
%% `scheduler@1.0' process takes (it used to wait the root's 30 minutes).
once(Key, St, Fun) -> once(Key, St, resend_ms(maps:get(cfg, St)), Fun).
once(Key, St0 = #{ sent := Sent }, Resend, Fun) ->
    St = planned(Key, St0),
    Now = os:system_time(millisecond),
    case Now - maps:get(Key, Sent, 0) < Resend of
        true -> St;
        false ->
            case Fun() of
                {ok, _} -> St#{ sent := Sent#{ Key => Now } };
                Other -> error({send_failed, Other})
            end
    end.

resend_ms(Cfg) ->
    case maps:get(<<"scheduler-device">>, Cfg, <<"scheduler@1.0">>) of
        <<"arweave-scheduler@1.0">> ->
            cfg_ms(Cfg, <<"arweave-resend-ms">>, ?ARWEAVE_RESEND_MS);
        _ -> ?RESEND_MS
    end.

%% How soon a member re-POSTs its own journalled root carrier.
repost_ms(Cfg) ->
    case maps:get(<<"scheduler-device">>, Cfg, <<"scheduler@1.0">>) of
        <<"arweave-scheduler@1.0">> ->
            min(resend_ms(Cfg), cfg_ms(Cfg, <<"arweave-repost-ms">>, ?ARWEAVE_REPOST_MS));
        _ -> ?RESEND_MS
    end.

%%% Signatures ----------------------------------------------------------------

%% @doc This node's signature over one withdrawal's release on its chain, as
%% 0x-hex. The chain's withdrawal id carries PUSD's namespace in the high word.
withdrawal_signature(W, Epoch, Cfg, Keys, Namespace) ->
    Chain = maps:get(<<"chain">>, W),
    C = maps:get(Chain, Cfg),
    Root = maps:get(<<"pusd">>, Cfg),
    Id = (Namespace bsl 32) bor hb_util:int(maps:get(<<"id">>, W)),
    Token = maps:get(<<"token">>, W),
    To = maps:get(<<"to">>, W),
    Amount = maps:get(<<"amount">>, W),
    Sig = case Chain of
        <<"base">> ->
            dev_bridge_attestor_sign:base_sign(
                dev_bridge_attestor_sign:base_release(hb_util:int(maps:get(<<"chain-id">>, C)),
                    maps:get(<<"contract">>, C), Root, Epoch, Id, Token, To, Amount),
                maps:get(base, Keys));
        <<"solana">> ->
            dev_bridge_attestor_sign:ed25519_sign(
                dev_bridge_attestor_sign:solana_release(maps:get(<<"program">>, C),
                    Root, Epoch, Id, Token, To, Amount),
                maps:get(solana, Keys));
        <<"sui">> ->
            dev_bridge_attestor_sign:ed25519_sign(
                dev_bridge_attestor_sign:sui_release(maps:get(<<"bridge">>, C),
                    Root, Epoch, Id, Token, To, Amount),
                maps:get(sui, Keys))
    end,
    <<"0x", (dev_bridge_attestor_sign:hex(Sig))/binary>>.

%% @doc The membership proposal's frozen epochs, which must describe the one
%% transition every chain contract accepts.
proposal_epochs(P) ->
    Prior = hb_util:int(maps:get(<<"priorEpoch">>, P)),
    Current = hb_util:int(maps:get(<<"currentEpoch">>, P)),
    New = hb_util:int(maps:get(<<"newEpoch">>, P)),
    case Prior =:= Current andalso New =:= Current + 1 of
        true -> {Current, New};
        false -> error({bad_proposal_epochs, Prior, Current, New})
    end.

%% @doc A migration preserves the current custodian epoch.
migration_epoch(P) ->
    Prior = hb_util:int(maps:get(<<"priorEpoch">>, P)),
    Current = hb_util:int(maps:get(<<"currentEpoch">>, P)),
    New = hb_util:int(maps:get(<<"newEpoch">>, P)),
    case Prior =:= Current andalso New =:= Current of
        true -> Current;
        false -> error({bad_migration_epochs, Prior, Current, New})
    end.

%% @doc The administration proposal's frozen current epoch.
admin_epoch(P) ->
    Prior = hb_util:int(maps:get(<<"priorEpoch">>, P)),
    Current = hb_util:int(maps:get(<<"currentEpoch">>, P)),
    New = hb_util:int(maps:get(<<"newEpoch">>, P)),
    Epoch = hb_util:int(maps:get(<<"epoch">>, P)),
    case Prior =:= Current andalso Current =:= New andalso New =:= Epoch of
        true -> Epoch;
        false -> error({bad_admin_epochs, Prior, Current, New, Epoch})
    end.

%% @doc Chain signatures carried by a majority-controlled administration vote.
%% Each binds the admin nonce the root froze for that chain (`admin.nonces'):
%% the chain accepts exactly its current nonce, once. A chain the decision
%% names no nonce for is never signed.
admin_vote_tags(P, Cfg, Keys) ->
    Id = integer_to_binary(hb_util:int(maps:get(<<"id">>, P))),
    Epoch = admin_epoch(P),
    EpochText = integer_to_binary(Epoch),
    Base = #{ <<"action">> => <<"Attestor-Vote">>, <<"proposalid">> => Id,
        <<"currentepoch">> => EpochText, <<"newepoch">> => EpochText },
    Admin = maps:get(<<"admin">>, P, #{}),
    case maps:get(<<"op">>, P) of
        <<"add-token">> ->
            Chain = maps:get(<<"chain">>, Admin),
            maps:merge(Base, admin_chain_signature(Chain, maps:get(<<"token">>, Admin),
                Epoch, admin_nonce(Admin, Chain), Cfg, Keys, 1));
        <<"unpause">> ->
            lists:foldl(fun(Chain, Acc) ->
                maps:merge(Acc, admin_chain_signature(Chain, zero_token(Chain),
                    Epoch, admin_nonce(Admin, Chain), Cfg, Keys, 2))
            end, Base, [C || C <- [<<"base">>, <<"solana">>, <<"sui">>],
                maps:is_key(C, maps:get(<<"nonces">>, Admin, #{}))]);
        _ -> Base
    end.

%% @doc The admin nonce the decision binds for `Chain': a whole number, or none.
admin_nonce(Admin, Chain) ->
    case maps:get(Chain, maps:get(<<"nonces">>, Admin, #{}), none) of
        N when is_integer(N), N >= 0 -> N;
        N -> error({bad_admin_nonce, Chain, N})
    end.

admin_chain_signature(<<"base">>, Token, Epoch, Nonce, Cfg, Keys, Action) ->
    C = maps:get(<<"base">>, Cfg),
    Root = maps:get(<<"pusd">>, Cfg),
    Sig = dev_bridge_attestor_sign:base_sign(
        dev_bridge_attestor_sign:base_admin(
            hb_util:int(maps:get(<<"chain-id">>, C)), maps:get(<<"contract">>, C),
            Root, Epoch, Nonce, Action, Token, true),
        maps:get(base, Keys)
    ),
    #{ <<"basesig">> => signature_hex(Sig) };
admin_chain_signature(<<"solana">>, Token, Epoch, Nonce, Cfg, Keys, Action) ->
    C = maps:get(<<"solana">>, Cfg),
    Root = maps:get(<<"pusd">>, Cfg),
    Sig = dev_bridge_attestor_sign:ed25519_sign(
        dev_bridge_attestor_sign:solana_admin(
            maps:get(<<"program">>, C), Root, Epoch, Nonce, Action, Token, true),
        maps:get(solana, Keys)
    ),
    #{ <<"solanasig">> => signature_hex(Sig) };
admin_chain_signature(<<"sui">>, Token, Epoch, Nonce, Cfg, Keys, Action) ->
    C = maps:get(<<"sui">>, Cfg),
    Root = maps:get(<<"pusd">>, Cfg),
    Sig = dev_bridge_attestor_sign:ed25519_sign(
        dev_bridge_attestor_sign:sui_admin(
            maps:get(<<"bridge">>, C), Root, Epoch, Nonce, Action, Token, true),
        maps:get(sui, Keys)
    ),
    #{ <<"suisig">> => signature_hex(Sig) }.

signature_hex(Sig) ->
    <<"0x", (dev_bridge_attestor_sign:hex(Sig))/binary>>.

zero_token(<<"base">>) -> <<"0x0000000000000000000000000000000000000000">>;
zero_token(<<"solana">>) -> <<"11111111111111111111111111111111">>;
zero_token(<<"sui">>) -> <<>>.

%% @doc This node's signature, per chain it runs, over an applied change: the
%% chain authorisation for the proposal's whole set at its epochs, for a
%% migration's exact old-root to successor transition, or for an
%% administration action. A chain this node does not run is left out.
proposal_signatures(#{ <<"kind">> := <<"admin">> } = P, Cfg, Keys) ->
    Tags = try admin_vote_tags(P, Cfg, Keys) catch _:_ -> #{} end,
    maps:from_list([{Chain, V} || {K, Chain} <- [{<<"basesig">>, <<"base">>},
        {<<"solanasig">>, <<"solana">>}, {<<"suisig">>, <<"sui">>}], V <- [maps:get(K, Tags, none)], V =/= none]);
proposal_signatures(#{ <<"op">> := <<"migrate">> } = P, Cfg, Keys) ->
    Epoch = migration_epoch(P),
    Root = maps:get(<<"pusd">>, Cfg),
    Successor = maps:get(<<"successor">>, P),
    per_chain(Cfg, #{
        <<"base">> => fun(B) -> dev_bridge_attestor_sign:base_sign(
            dev_bridge_attestor_sign:base_root(hb_util:int(maps:get(<<"chain-id">>, B)),
                maps:get(<<"contract">>, B), Epoch, Root, Successor), maps:get(base, Keys)) end,
        <<"solana">> => fun(Sol) -> dev_bridge_attestor_sign:ed25519_sign(
            dev_bridge_attestor_sign:solana_root(maps:get(<<"program">>, Sol),
                Epoch, Root, Successor), maps:get(solana, Keys)) end,
        <<"sui">> => fun(Sui) -> dev_bridge_attestor_sign:ed25519_sign(
            dev_bridge_attestor_sign:sui_root(maps:get(<<"bridge">>, Sui),
                Epoch, Root, Successor), maps:get(sui, Keys)) end});
proposal_signatures(P, Cfg, Keys) ->
    Set = maps:get(<<"set">>, P),
    {CurrentEpoch, NewEpoch} = proposal_epochs(P),
    Root = maps:get(<<"pusd">>, Cfg),
    Field = fun(K) -> [maps:get(K, M) || M <- Set] end,
    per_chain(Cfg, #{
        <<"base">> => fun(B) -> dev_bridge_attestor_sign:base_sign(
            dev_bridge_attestor_sign:base_attestors(hb_util:int(maps:get(<<"chain-id">>, B)),
                maps:get(<<"contract">>, B), Root, CurrentEpoch, NewEpoch,
                Field(<<"base">>)), maps:get(base, Keys)) end,
        <<"solana">> => fun(Sol) -> dev_bridge_attestor_sign:ed25519_sign(
            dev_bridge_attestor_sign:solana_attestors(maps:get(<<"program">>, Sol),
                Root, CurrentEpoch, NewEpoch, Field(<<"solana">>)), maps:get(solana, Keys)) end,
        <<"sui">> => fun(Sui) -> dev_bridge_attestor_sign:ed25519_sign(
            dev_bridge_attestor_sign:sui_attestors(maps:get(<<"bridge">>, Sui),
                Root, CurrentEpoch, NewEpoch, Field(<<"sui">>)), maps:get(sui, Keys)) end}).

per_chain(Cfg, Signers) ->
    maps:from_list([{Chain, <<"0x", (dev_bridge_attestor_sign:hex(Sig))/binary>>}
        || {Chain, Sign} <- maps:to_list(Signers), C <- [maps:get(Chain, Cfg, none)], C =/= none,
        Sig <- [try Sign(C) catch _:_ -> skip end], Sig =/= skip]).

%%% Succession ----------------------------------------------------------------

%% Move to the successor if it checks out; otherwise stay, say why, and keep
%% attesting here (this PUSD still owes its pending withdrawals).
follow(Succ, Info, View, St = #{ cfg := Cfg }) ->
    Here = maps:get(<<"pusd">>, Cfg),
    Next = case view(Succ, St) of
        {ok, SuccView, _} -> key(<<"bridgeinfo">>, SuccView);
        {not_yet, _} -> #{}
    end,
    case successor_ok(Info, Next, Here) of
        true ->
            Cfg2 = Cfg#{ <<"pusd">> => Succ },
            save_follow(Cfg2),
            ?event(bridge, {followed, {from, Here}, {to, Succ}}),
            St#{ cfg := Cfg2, deposits := #{}, releases := #{}, sent := #{}, namespace := 0,
                last_pass := os:system_time(millisecond), last_error := null };
        {false, Why} ->
            St2 = attest(Info, View, St),
            St2#{ last_error := <<"not following ", Succ/binary, ": ", Why/binary>> }
    end.

%% @doc Does `Next' (the successor's bridgeinfo) carry on from `Info' (the
%% bridgeinfo of `Here')? It must name `Here' back and hold the same members,
%% keys and epoch: the set that voted to move is the set that arrives.
successor_ok(Info, Next, Here) ->
    Members = fun(I) ->
        [[maps:get(K, M, <<>>) || K <- [<<"ao">>, <<"base">>, <<"solana">>, <<"sui">>]]
            || M <- maps:get(<<"attestors">>, I, [])]
    end,
    Epoch = fun(I) -> hb_util:int(maps:get(<<"epoch">>, I, -1)) end,
    case {Next =:= #{}, maps:get(<<"predecessor">>, Next, <<>>) =:= Here,
            Members(Next) =:= Members(Info), Epoch(Next) =:= Epoch(Info)} of
        {true, _, _, _} -> {false, <<"its bridgeinfo cannot be read">>};
        {_, false, _, _} -> {false, <<"it does not name this PUSD">>};
        {_, _, false, _} -> {false, <<"its set differs">>};
        {_, _, _, false} -> {false, <<"its epoch differs">>};
        _ -> true
    end.

follow_file(Cfg) -> maps:get(<<"follow-file">>, Cfg, <<"bridge-follow.json">>).

%% Each chain's `rpc-file', read into its `rpc' in the loop's own state only:
%% the node message keeps the path, never the URL. An unreadable file stops
%% the loop at start.
rpc_files(Cfg) ->
    maps:map(
        fun(_Chain, #{ <<"rpc-file">> := File } = C) ->
                {ok, Url} = file:read_file(File),
                C#{ <<"rpc">> => string:trim(Url) };
           (_Key, Value) -> Value
        end,
        Cfg
    ).

%% The configured PUSD, or where the node has followed it to since.
load_follow(Cfg) ->
    Genesis = maps:get(<<"pusd">>, Cfg),
    case file:read_file(follow_file(Cfg)) of
        {ok, Bin} ->
            case catch hb_json:decode(Bin) of
                #{ <<"genesis">> := Genesis, <<"pusd">> := Pusd } -> Cfg#{ <<"pusd">> => Pusd,
                    <<"genesis">> => Genesis };
                _ -> Cfg#{ <<"genesis">> => Genesis }
            end;
        _ -> Cfg#{ <<"genesis">> => Genesis }
    end.

save_follow(Cfg) ->
    File = follow_file(Cfg),
    Tmp = <<File/binary, ".tmp">>,
    ok = file:write_file(Tmp, hb_json:encode(#{ <<"genesis">> => maps:get(<<"genesis">>, Cfg),
        <<"pusd">> => maps:get(<<"pusd">>, Cfg) })),
    ok = file:rename(Tmp, File).

%%% AO ------------------------------------------------------------------------

%% Commit with the node's wallet and post to PUSD's scheduler, as any wallet
%% client does. What becomes of it, the node learns from its replica.
send(Tags, #{ cfg := Cfg, opts := Opts }) ->
    Pusd = maps:get(<<"pusd">>, Cfg),
    send_at(Pusd, maps:get(<<"scheduler-url">>, Cfg), Tags,
        #{ cfg => Cfg, opts => Opts }).

send_at(Process, Node, Tags, #{ cfg := Cfg, opts := Opts }) ->
    Res = case maps:get(<<"scheduler-device">>, Cfg, <<"scheduler@1.0">>) of
        <<"arweave-scheduler@1.0">> -> send_l1(Process, Tags, Opts);
        _ -> post_scheduled(Process, Node, Tags, Opts)
    end,
    ?event(bridge, {sent, maps:get(<<"action">>, Tags), Res}),
    Res.

%% A fast ledger is scheduled by its own node (`scheduler@1.0'), whatever
%% device orders the root: an L1 transaction addressed to it is never read.
send_lane(Ledger, Node, Tags, #{ opts := Opts }) ->
    Res = post_scheduled(Ledger, Node, Tags, Opts),
    ?event(bridge, {sent, maps:get(<<"action">>, Tags), Res}),
    Res.

post_scheduled(Process, Node, Tags, Opts) ->
    % `subject: self' or the local scheduler schedules the request body.
    Signed = hb_message:commit(Tags#{ <<"target">> => Process,
        <<"type">> => <<"Message">>, <<"subject">> => <<"self">> },
        Opts, <<"httpsig@1.0">>),
    hb_http:post(Node, <<"/", Process/binary, "~process@1.0/schedule">>, Signed, Opts).

%% An Arweave-scheduled process accepts only a signed, data-free L1 transaction
%% header. `Assign-To' routes it without paying the one-time native-recipient
%% premium for a process id that can never own a private key.
send_l1(Process, Tags, Opts) ->
    maybe
        {ok, Price0} ?= hb_ao:resolve(
            #{ <<"device">> => <<"arweave@2.9">> },
            #{ <<"path">> => <<"/price">>, <<"size">> => 0 },
            Opts
        ),
        {ok, Anchor} ?= hb_ao:resolve(
            #{ <<"device">> => <<"arweave@2.9">> },
            #{ <<"path">> => <<"/tx_anchor">> },
            Opts
        ),
        Wallet = hb_opts:get(priv_wallet, no_viable_wallet, Opts),
        Unsigned = l1_unsigned(Process, Tags),
        Signed = ar_tx:normalize(ar_tx:sign(
            Unsigned#tx{ anchor = Anchor, reward = hb_util:int(Price0) },
            Wallet
        )),
        Committed = hb_message:convert(
            Signed, <<"structured@1.0">>, <<"tx@1.0">>, Opts
        ),
        hb_ao:resolve(
            #{ <<"device">> => <<"arweave@2.9">> },
            Committed#{ <<"path">> => <<"tx">>, <<"method">> => <<"POST">> },
            Opts
        )
    end.

l1_unsigned(Process, Tags) ->
    AppTags = [{K, hb_util:bin(V)} || {K, V} <- lists:sort(maps:to_list(Tags))],
    ar_tx:normalize(#tx{
        format = 2,
        data = <<>>,
        data_size = 0,
        tags = [{<<"Assign-To">>, Process}, {<<"Type">>, <<"Message">>} | AppTags]
    }).

%% PUSD (`Pusd', the configured one or a successor) as this node computed it:
%% `{ok, View, Replica}' with the replica's slot and where it stopped, if it
%% did; `{not_yet, Why}' while no slot has verified.
%%
%% Through the replica's owner (`replica_owner/0'), a slice at a time until
%% the replica is at its head or the pass's deadline has passed, so a request
%% to the endorser waits one slice of a catch-up, never all of it.
view(Pusd, St = #{ cfg := Cfg, opts := Opts }) ->
    Dir = hb_util:bin(maps:get(<<"replica-dir">>, Cfg, <<"bridge-replica">>)),
    sliced_view(Pusd, maps:get(<<"scheduler-url">>, Cfg), Opts, Dir,
        maps:get(replica_deadline, St, infinity),
        cfg_ms(Cfg, <<"replica-slice-ms">>, ?REPLICA_SLICE_MS), St).

sliced_view(Pusd, Url, Opts, Dir, Deadline, Slice, St) ->
    Until = min(Deadline, erlang:monotonic_time(millisecond) + Slice),
    Result = replica_call(Pusd, Url, #{ opts => Opts, dir => Dir, deadline => Until }, St),
    Now = erlang:monotonic_time(millisecond),
    Why = case Result of
        {ok, _, _, #{ stopped := Stopped }} -> Stopped;
        {not_yet, Text} -> Text
    end,
    % Cut short by this slice, with the deadline still ahead: another slice.
    case Now >= Until andalso Now < Deadline andalso catching(Why) of
        true -> sliced_view(Pusd, Url, Opts, Dir, Deadline, Slice, St);
        false ->
            case Result of
                {ok, State, ROpts, Replica} -> {ok, {State, ROpts}, Replica};
                {not_yet, _} -> Result
            end
    end.

%% A replica's `stopped' that says it is behind (`lib_bridge_replica'
%% `catching_up/1'), not stopped on a slot it refused.
catching(<<"catching up", _/binary>>) -> true;
catching(_) -> false.

lane_view(Ledger, Node, St = #{ cfg := Cfg, opts := Opts }) ->
    BaseDir = hb_util:bin(maps:get(<<"replica-dir">>, Cfg, <<"bridge-replica">>)),
    Dir = <<BaseDir/binary, "/lane-", Ledger/binary>>,
    case lib_bridge_replica:view(Ledger, Node, replica_args(Opts, Dir, St)) of
        {ok, State, ROpts, Replica} -> {ok, {State, ROpts}, Replica};
        {not_yet, Why} -> {not_yet, Why}
    end.

%% A replica is brought forward only until this pass's deadline (`pass/1').
replica_args(Opts, Dir, St) ->
    #{ opts => Opts, dir => Dir, deadline => maps:get(replica_deadline, St, infinity) }.

%% One key of a view, as decoded JSON; #{} when absent.
key(Key, {State, ROpts}) -> json_value(hb_ao:get(Key, State, not_found, ROpts)).

%% A key of PUSD's state as decoded JSON: PUSD keeps its tables as JSON text.
json_value(V) when is_map(V); is_list(V) -> V;
json_value(Bin) when is_binary(Bin) ->
    case catch hb_json:decode(Bin) of
        V when is_map(V); is_list(V) -> V;
        _ -> #{}
    end;
json_value(_) -> #{}.

%% @doc Has PUSD minted `<chain>:<nonce>'? Its published watermark says.
minted(Info, Chain, Nonce) ->
    P = maps:get(Chain, maps:get(<<"processed">>, Info, #{}), #{}),
    Nonce =< hb_util:int(maps:get(<<"floor">>, P, 0))
        orelse lists:member(Nonce, [hb_util:int(N) || N <- maps:get(<<"above">>, P, [])]).

deposit_id(Chain, N) -> <<Chain/binary, ":", (integer_to_binary(N))/binary>>.

%% A chain withdrawal id is PUSD's only if its high word is PUSD's namespace,
%% which PUSD publishes in `bridgeinfo'.
local_withdrawal(ChainId, #{ namespace := Ns }) ->
    case ChainId bsr 32 of
        Ns -> integer_to_binary(ChainId band 16#FFFFFFFF);
        _ -> false
    end.

%%% Keys and state on disk ----------------------------------------------------

%% The chain keys and the committee's BLS key, made on first start: hex
%% 32-byte secrets, and the BLS public key beside its secret. A key file
%% from before the BLS key gains one, written once and never replaced: a
%% node's registered BLS key is as permanent as its chain keys. The file is
%% owner-only before a secret byte is in it, and no endpoint returns a secret.
load_keys(File) ->
    case file:read_file(File) of
        {ok, Bin} ->
            K = hb_json:decode(Bin),
            Keys = #{ base => unhex(maps:get(<<"base">>, K)), solana => unhex(maps:get(<<"solana">>, K)),
               sui => unhex(maps:get(<<"sui">>, K)) },
            case {maps:find(<<"bls">>, K), maps:find(<<"bls-public">>, K)} of
                {{ok, Secret}, {ok, Public}} -> Keys#{ bls => {unhex(Secret), unhex(Public)} };
                {error, error} ->
                    WithBls = Keys#{ bls => new_bls_key() },
                    write_keys(File, WithBls),
                    WithBls;
                _ -> error(bls_key_file_is_partial)
            end;
        {error, enoent} ->
            K = #{ base => crypto:strong_rand_bytes(32), solana => crypto:strong_rand_bytes(32),
                   sui => crypto:strong_rand_bytes(32), bls => new_bls_key() },
            write_keys(File, K),
            K
    end.

new_bls_key() ->
    {Secret, Public} = blst_nif:keygen(crypto:strong_rand_bytes(32)),
    {Secret, Public}.

write_keys(File, K) ->
    {Secret, Public} = maps:get(bls, K),
    Fields = [{<<"base">>, maps:get(base, K)}, {<<"solana">>, maps:get(solana, K)},
        {<<"sui">>, maps:get(sui, K)}, {<<"bls">>, Secret}, {<<"bls-public">>, Public}],
    Tmp = <<(hb_util:bin(File))/binary, ".tmp">>,
    ok = file:write_file(Tmp, <<>>),
    ok = file:change_mode(Tmp, 8#600),
    ok = file:write_file(Tmp, hb_json:encode(maps:from_list(
        [{N, dev_bridge_attestor_sign:hex(V)} || {N, V} <- Fields])), [raw, binary, sync]),
    ok = file:rename(Tmp, File).

unhex(<<"0x", H/binary>>) -> dev_bridge_attestor_sign:unhex(H);
unhex(H) -> dev_bridge_attestor_sign:unhex(H).

public_keys(#{ me := Me, keys := K }) ->
    #{
        <<"ao">> => Me,
        <<"base">> => dev_bridge_attestor_sign:base_address(maps:get(base, K)),
        <<"solana">> => dev_bridge_attestor_sign:base58_encode(dev_bridge_attestor_sign:ed25519_public(maps:get(solana, K))),
        <<"sui">> => <<"0x", (dev_bridge_attestor_sign:hex(dev_bridge_attestor_sign:ed25519_public(maps:get(sui, K))))/binary>>,
        <<"bls">> => <<"0x", (dev_bridge_attestor_sign:hex(element(2, maps:get(bls, K))))/binary>>,
        <<"blsPop">> => bls_possession(Me, maps:get(bls, K))
    }.

%% @doc This node's proof of possession of its BLS key, for its registration.
bls_possession(Me, {Secret, Public}) ->
    <<"0x", (dev_bridge_attestor_sign:hex(blst_nif:sign(Secret,
        lib_bridge_bls:possession_bytes(Me, Public), lib_bridge_bls:pop_dst())))/binary>>.

%% Cursors, deposits and releases. A file holding only cursors (the old shape)
%% loads with nothing waiting.
load_state(Cfg) ->
    case file:read_file(maps:get(<<"state-file">>, Cfg, <<"bridge-state.json">>)) of
        {ok, Bin} ->
            case hb_json:decode(Bin) of
                #{ <<"cursors">> := C } = S ->
                    {C, events_in(maps:get(<<"deposits">>, S, #{})),
                        events_in(maps:get(<<"releases">>, S, #{}))};
                C -> {C, #{}, #{}}
            end;
        _ -> {#{}, #{}, #{}}
    end.

save_state(Cfg, #{ cursors := C, deposits := D, releases := R }) ->
    File = maps:get(<<"state-file">>, Cfg, <<"bridge-state.json">>),
    Tmp = <<File/binary, ".tmp">>,
    ok = file:write_file(Tmp, hb_json:encode(#{ <<"cursors">> => C,
        <<"deposits">> => events_out(D), <<"releases">> => events_out(R) })),
    ok = file:rename(Tmp, File).

%% An event is a map with atom keys and `kind' an atom; on disk, all binaries.
events_out(M) ->
    maps:map(fun(_, E) -> maps:fold(fun(K, V, A) -> A#{ atom_to_binary(K) =>
        case is_atom(V) of true -> atom_to_binary(V); false -> V end } end, #{}, E) end, M).

events_in(M) ->
    maps:map(fun(_, E) -> maps:fold(fun
        (<<"kind">>, V, A) -> A#{ kind => binary_to_existing_atom(V) };
        (K, V, A) -> A#{ binary_to_existing_atom(K) => V }
    end, #{}, E) end, M).

%% Only the host of each RPC: the path or query may carry its key.
rpc_hosts(Cfg) ->
    Host = fun(Url) ->
        case catch uri_string:parse(Url) of
            #{ host := H } -> H;
            _ -> null
        end
    end,
    Rpc = fun(Chain, Key, Default) ->
        case maps:get(Chain, Cfg, undefined) of
            C when is_map(C) -> [{Chain, Host(maps:get(Key, C, Default))}];
            _ -> []
        end
    end,
    maps:from_list(Rpc(<<"base">>, <<"rpc">>, null) ++ Rpc(<<"solana">>, <<"rpc">>, null)
        ++ Rpc(<<"sui">>, <<"graphql">>, <<"https://graphql.mainnet.sui.io/graphql">>)
        ++ [{<<"scheduler-url">>, Host(N)} || N <- [maps:get(<<"scheduler-url">>, Cfg, undefined)],
            N =/= undefined]).

status_view(St) ->
    #{
        <<"ao">> => maps:get(me, St),
        <<"pusd">> => maps:get(<<"pusd">>, maps:get(cfg, St)),
        <<"member">> => maps:get(member, St),
        <<"cursors">> => maps:get(cursors, St),
        <<"waiting-deposits">> => maps:size(maps:get(deposits, St)),
        <<"waiting-acks">> => maps:size(maps:get(releases, St)),
        <<"last-pass">> => maps:get(last_pass, St),
        <<"last-error">> => maps:get(last_error, St),
        <<"root-publication-running">> => map_size(maps:get(root_publications, St, #{})) > 0,
        <<"root-publications-running">> => map_size(maps:get(root_publications, St, #{})),
        <<"root-publication-error">> => maps:get(root_publication_error, St, null),
        <<"replica">> => maps:get(replica, St, null),
        <<"skipped">> => [#{ <<"item">> => K, <<"reason">> => V }
            || {K, V} <- lists:sort(maps:to_list(maps:get(skipped, St, #{})))],
        <<"rpcs">> => rpc_hosts(maps:get(cfg, St))
    }.

%%% Tests ---------------------------------------------------------------------

rpc_files_test() ->
    File = <<"/tmp/bridge-rpc-files-test.txt">>,
    ok = file:write_file(File, <<"https://rpc.example/v2/KEY
">>),
    Cfg = rpc_files(#{ <<"pusd">> => <<"p">>,
        <<"base">> => #{ <<"rpc-file">> => File, <<"chain-id">> => 8453 },
        <<"sui">> => #{ <<"package">> => <<"x">> } }),
    ?assertEqual(<<"https://rpc.example/v2/KEY">>, maps:get(<<"rpc">>, maps:get(<<"base">>, Cfg))),
    ?assertEqual(#{ <<"package">> => <<"x">> }, maps:get(<<"sui">>, Cfg)),
    ?assertEqual(<<"p">>, maps:get(<<"pusd">>, Cfg)).

%% A backlog is certified oldest first, a bounded number per pass, each with
%% the lane's lock time; settled and ineligible moves are skipped first.
move_root_plans_are_oldest_first_and_bounded_test() ->
    Lane = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Lane2 = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Holder = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Row = fun(Id) -> #{<<"id">> => integer_to_binary(Id), <<"status">> => <<"pending">>,
        <<"source">> => Lane, <<"destination">> => Lane2, <<"account">> => Holder,
        <<"quantity">> => <<"1">>, <<"at">> => 1794768759000 + Id} end,
    Allowed = #{Lane => #{}, Lane2 => #{}},
    Backlog = [Row(Id) || Id <- lists:reverse(lists:seq(1, 300))],
    Settled = [#{<<"key">> => <<Lane/binary, "|1">>}],
    Plans = move_root_plans(7, Lane, [#{<<"id">> => <<"x">>} | Backlog], Settled, Allowed),
    ?assertEqual(?MOVE_PLAN_LIMIT, length(Plans)),
    Ids = [maps:get(<<"move-id">>, T) || {root, _, T} <- Plans],
    ?assertEqual([integer_to_binary(I) || I <- lists:seq(2, ?MOVE_PLAN_LIMIT + 1)], Ids),
    {root, Key, First} = hd(Plans),
    ?assertEqual(<<"ledger-move-root:", Lane/binary, "|2">>, Key),
    ?assertEqual(<<"1794768759002">>, maps:get(<<"move-at">>, First)),
    % A row without a lock time plans as before, without one.
    [{root, _, Bare}] = move_root_plans(7, Lane, [maps:remove(<<"at">>, Row(5))], [], Allowed),
    ?assertNot(maps:is_key(<<"move-at">>, Bare)).

next_interval_test() ->
    Cfg = #{ <<"interval">> => 15000, <<"fast-interval">> => 1000 },
    ?assertEqual(1000, next_interval(Cfg, 2000, 1999)),
    ?assertEqual(15000, next_interval(Cfg, 2000, 2000)),
    ?assertEqual(5000, next_interval(#{}, 0, 1)).

resend_interval_test() ->
    ?assertEqual(?RESEND_MS, resend_ms(#{})),
    ?assertEqual(?ARWEAVE_RESEND_MS,
        resend_ms(#{ <<"scheduler-device">> => <<"arweave-scheduler@1.0">> })),
    ?assertEqual(900000, resend_ms(#{
        <<"scheduler-device">> => <<"arweave-scheduler@1.0">>,
        <<"arweave-resend-ms">> => 900000
    })),
    ?assertEqual(18 * 60000, ?ARWEAVE_RESEND_MS),
    ?assertEqual(?RESEND_MS, repost_ms(#{})),
    ?assertEqual(?ARWEAVE_REPOST_MS,
        repost_ms(#{ <<"scheduler-device">> => <<"arweave-scheduler@1.0">> })),
    % A re-POST never waits longer than a takeover would.
    ?assertEqual(60000, repost_ms(#{
        <<"scheduler-device">> => <<"arweave-scheduler@1.0">>,
        <<"arweave-resend-ms">> => 60000 })).

%% A nudge brings one idle pass forward; only a pass that finds new work
%% makes the node fast. A stream of nudges costs at most one extra pass per
%% timed pass, and none at all while fast.
nudge_test() ->
    Cfg = #{ <<"interval">> => 15000, <<"fast-window">> => 100000 },
    St0 = #{ cfg => Cfg, nudge => ready, fast_until => 0 },
    {ok, St1} = nudge_accept(1000, St0),
    ?assertMatch(#{ nudge := pending }, St1),
    % Until that pass runs, more nudges change nothing.
    ?assertEqual(ignore, nudge_accept(1001, St1)),
    % The nudged pass found nothing: no fast mode, and nudges wait for the
    % next timed pass.
    St2 = pass_done(2000, St1#{ found_work => false }),
    ?assertMatch(#{ nudge := spent, fast_until := 0 }, St2),
    ?assertEqual(15000, next_interval(Cfg, 0, 2000)),
    ?assertEqual(ignore, nudge_accept(3000, St2)),
    St3 = pass_done(17000, St2#{ found_work => false }),
    ?assertMatch(#{ nudge := ready, fast_until := 0 }, St3),
    % A nudged pass that finds work arms fast mode for one window.
    {ok, St4} = nudge_accept(18000, St3),
    St5 = pass_done(19000, St4#{ found_work => true }),
    ?assertMatch(#{ nudge := ready, fast_until := 119000 }, St5),
    ?assertEqual(1000, next_interval(Cfg#{ <<"fast-interval">> => 1000 }, 119000, 20000)),
    % While fast, a nudge has nothing to bring forward and arms nothing.
    ?assertEqual(ignore, nudge_accept(20000, St5)),
    % Fast mode lasts only while passes keep finding new work.
    St6 = pass_done(21000, St5#{ found_work => false }),
    ?assertMatch(#{ fast_until := 119000 }, St6),
    ?assertMatch(#{ fast_until := 122000 }, pass_done(22000, St6#{ found_work => true })),
    % A timed pass with work also arms it; the nudge stays ready.
    ?assertMatch(#{ nudge := ready, fast_until := 300000 },
        pass_done(200000, St3#{ found_work => true })).

%% A replica the budget cut short keeps the loop fast; one stopped on a slot
%% it cannot verify does not, or it would pass hot forever.
replica_behind_test() ->
    Now = erlang:monotonic_time(millisecond),
    Past = #{ replica_deadline => Now - 1 },
    Future = #{ replica_deadline => Now + 60000 },
    ?assertNot(replica_cut(null, Past)),
    ?assert(replica_cut(<<"catching up">>, Past)),
    ?assertNot(replica_cut(<<"did not verify at slot 9">>, Future)),
    ?assertNot(replica_cut(<<"catching up">>, #{})),
    % Once behind, a later replica at its head does not clear it.
    St = replica_behind(null, replica_behind(<<"catching up">>, Past)),
    ?assertMatch(#{ replicas_behind := true }, St),
    Cfg = #{ <<"fast-window">> => 100000 },
    Base = #{ cfg => Cfg, nudge => ready, fast_until => 0, found_work => false },
    ?assertMatch(#{ fast_until := 101000 }, pass_done(1000, Base#{ replicas_behind => true })),
    ?assertMatch(#{ fast_until := 0 }, pass_done(1000, Base#{ replicas_behind => false })).

%% The replica budget is fresh for the lanes, whatever the pass spent before.
replica_budget_test() ->
    St = replica_budget(#{ cfg => #{ <<"replica-budget-ms">> => 20000 },
        replica_deadline => 0 }),
    Left = maps:get(replica_deadline, St) - erlang:monotonic_time(millisecond),
    ?assert(Left > 19000 andalso Left =< 20000).

%% Base is read in windows up to the head, at most `log-windows' a pass.
scan_base_windows_test() ->
    Self = self(),
    Scan = fun(From, To) -> Self ! {window, From, To}, {ok, [From]} end,
    C = #{ <<"log-range">> => 1000, <<"log-windows">> => 3 },
    % 2,500 blocks behind: three windows reach the head in one pass.
    ?assertEqual({ok, [1001, 2001, 3001], 3500}, scan_base_with(C, 1000, 3500, Scan)),
    ?assertEqual([{1001, 2000}, {2001, 3000}, {3001, 3500}], windows_read()),
    % Further behind than the cap: stop after three, the next pass resumes.
    ?assertEqual({ok, [1001, 2001, 3001], 4000}, scan_base_with(C, 1000, 9000, Scan)),
    ?assertEqual(3, length(windows_read())),
    % At the head: nothing read, the cursor stays.
    ?assertEqual({ok, [], 9000}, scan_base_with(C, 9000, 9000, Scan)),
    ?assertEqual([], windows_read()),
    % The first window failing is the scan failing.
    ?assertEqual({error, rpc}, scan_base_with(C, 1000, 9000, fun(_, _) -> {error, rpc} end)),
    % A later window failing keeps what was read, cursor at its end.
    Later = fun(From, _To) when From > 2000 -> {error, rpc};
               (From, _To) -> {ok, [From]} end,
    ?assertEqual({ok, [1001], 2000}, scan_base_with(C, 1000, 9000, Later)),
    % No cursor yet: from `from-block'.
    ?assertEqual({ok, [500, 1500, 2500], 3499},
        scan_base_with(C#{ <<"from-block">> => 500 }, undefined, 9000, fun(F, _) -> {ok, [F]} end)),
    % Unconfigured, a pass reads up to 50 windows of 2,000 blocks.
    ?assertEqual({ok, [], 100000}, scan_base_with(#{}, 0, 200000, fun(_, _) -> {ok, []} end)).

windows_read() ->
    receive {window, From, To} -> [{From, To} | windows_read()] after 0 -> [] end.

%% New work is a chain event or a key the last pass did not plan or sign;
%% the same plan again, however long it stays pending, is none.
found_work_test() ->
    Sigs = #{ withdrawal => #{ <<"5">> => <<"0xs">> }, proposal => #{} },
    First = found_work([], #{}, #{ planned => [<<"root-cert:1:mint:a">>], chain_sigs => Sigs }),
    ?assertMatch(#{ found_work := true }, First),
    Again = found_work([], First, #{ planned => [<<"root-cert:1:mint:a">>], chain_sigs => Sigs }),
    ?assertMatch(#{ found_work := false }, Again),
    ?assertMatch(#{ found_work := true }, found_work([#{ kind => deposit }], Again,
        #{ planned => [<<"root-cert:1:mint:a">>], chain_sigs => Sigs })),
    ?assertMatch(#{ found_work := true }, found_work([], Again,
        #{ planned => [<<"root-cert:1:mint:a">>],
            chain_sigs => Sigs#{ proposal => #{ <<"2">> => #{} } } })),
    ?assertMatch(#{ found_work := false }, found_work([], Again, #{ planned => [], chain_sigs => #{} })).

%% A root publication journal (and its `.tmp') is deleted once a complete
%% pass no longer plans its key; a planned key and the publication in
%% flight keep theirs, and a pass that skipped something deletes nothing.
root_journal_sweep_test() ->
    Dir = <<"/tmp/root-journal-sweep-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>>,
    ok = file:make_dir(Dir),
    Root = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Cfg = #{ <<"pusd">> => Root, <<"state-file">> => <<Dir/binary, "/state.json">> },
    J = fun(K) -> root_journal(Cfg, Root, K) end,
    Files = [J(<<"planned">>), J(<<"landed">>), <<(J(<<"landed">>))/binary, ".tmp">>,
        J(<<"flight">>), <<(J(<<"flight">>))/binary, ".tmp">>, <<Dir/binary, "/state.json">>,
        <<Dir/binary, "/keys.json">>],
    [ok = file:write_file(F, <<"x">>) || F <- Files],
    St = #{ cfg => Cfg, planned => [<<"planned">>, <<"once-key">>],
        root_publications => #{<<"flight">> => {self(), make_ref()}} },
    sweep_root_journals(St#{ skipped => #{ <<"ledger:x">> => <<"down">> } }),
    ?assert(lists:all(fun filelib:is_regular/1, Files)),
    sweep_root_journals(St#{ skipped => #{} }),
    {Gone, Kept} = lists:partition(fun(F) -> binary:match(F, J(<<"landed">>)) =/= nomatch end, Files),
    ?assertEqual([], [F || F <- Gone, filelib:is_regular(F)]),
    ?assert(lists:all(fun filelib:is_regular/1, Kept)),
    % Nothing planned and nothing in flight: every journal goes, nothing else.
    sweep_root_journals(#{ cfg => Cfg, skipped => #{}, planned => [] }),
    ?assertEqual([<<Dir/binary, "/keys.json">>, <<Dir/binary, "/state.json">>],
        lists:sort([F || F <- Files, filelib:is_regular(F)])).

state_file_test() ->
    Dir = <<"/tmp/bridge-state-test">>,
    _ = file:make_dir(Dir),
    File = <<Dir/binary, "/state.json">>,
    Cfg = #{ <<"state-file">> => File },
    % The old shape: cursors alone.
    ok = file:write_file(File, hb_json:encode(#{ <<"base">> => 5 })),
    ?assertEqual({#{ <<"base">> => 5 }, #{}, #{}}, load_state(Cfg)),
    D = #{ <<"base:3">> => #{ kind => deposit, chain => <<"base">>, nonce => 3, token => <<"0xt">>,
        recipient => <<"r">>, amount => <<"10">>, tx => <<"0xa">> } },
    R = #{ <<"7">> => #{ kind => released, chain => <<"sui">>, id => 7, tx => <<"d">> } },
    save_state(Cfg, #{ cursors => #{ <<"base">> => 6 }, deposits => D, releases => R }),
    ?assertEqual({#{ <<"base">> => 6 }, D, R}, load_state(Cfg)).

key_file_mode_test() ->
    Dir = <<"/tmp/bridge-keys-test">>,
    _ = file:make_dir(Dir),
    File = <<Dir/binary, "/keys.json">>,
    _ = file:delete(File),
    K = load_keys(File),
    {ok, Info} = file:read_file_info(File),
    ?assertEqual(8#600, element(8, Info) band 8#777),
    ?assertEqual(K, load_keys(File)).

rpc_hosts_test() ->
    Cfg = #{ <<"scheduler-url">> => <<"https://hyperbeam.tylerw.ai">>,
        <<"base">> => #{ <<"rpc">> => <<"https://base-mainnet.g.alchemy.com/v2/SECRET">> },
        <<"solana">> => #{ <<"rpc">> => <<"https://solana-mainnet.g.alchemy.com/v2/SECRET?x=1">> },
        <<"sui">> => #{ <<"package">> => <<"0x1">> } },
    ?assertEqual(#{ <<"base">> => <<"base-mainnet.g.alchemy.com">>,
        <<"solana">> => <<"solana-mainnet.g.alchemy.com">>, <<"sui">> => <<"graphql.mainnet.sui.io">>,
        <<"scheduler-url">> => <<"hyperbeam.tylerw.ai">> }, rpc_hosts(Cfg)).

proposal_epochs_test() ->
    ?assertEqual({4, 5}, proposal_epochs(#{ <<"priorEpoch">> => 4,
        <<"currentEpoch">> => 4, <<"newEpoch">> => 5 })),
    ?assertError({bad_proposal_epochs, 3, 4, 5}, proposal_epochs(#{
        <<"priorEpoch">> => 3, <<"currentEpoch">> => 4, <<"newEpoch">> => 5 })),
    ?assertError({bad_proposal_epochs, 4, 4, 6}, proposal_epochs(#{
        <<"priorEpoch">> => 4, <<"currentEpoch">> => 4, <<"newEpoch">> => 6 })),
    ?assertEqual(4, migration_epoch(#{ <<"priorEpoch">> => 4,
        <<"currentEpoch">> => 4, <<"newEpoch">> => 4 })),
    ?assertError({bad_migration_epochs, 4, 4, 5}, migration_epoch(#{
        <<"priorEpoch">> => 4, <<"currentEpoch">> => 4, <<"newEpoch">> => 5 })).

successor_ok_test() ->
    Here = <<"here">>,
    Set = [#{ <<"ao">> => <<"a">>, <<"base">> => <<"0x1">>, <<"solana">> => <<"S">>, <<"sui">> => <<"0x2">>,
        <<"operator">> => <<"o">> }],
    Info = #{ <<"attestors">> => Set, <<"epoch">> => 3, <<"successor">> => <<"next">> },
    Next = #{ <<"attestors">> => Set, <<"epoch">> => 3, <<"predecessor">> => Here },
    ?assertEqual(true, successor_ok(Info, Next, Here)),
    ?assertMatch({false, _}, successor_ok(Info, #{}, Here)),
    ?assertMatch({false, _}, successor_ok(Info, Next#{ <<"predecessor">> => <<"other">> }, Here)),
    ?assertMatch({false, _}, successor_ok(Info, maps:remove(<<"predecessor">>, Next), Here)),
    ?assertMatch({false, _}, successor_ok(Info, Next#{ <<"epoch">> => 4 }, Here)),
    Other = [(hd(Set))#{ <<"sui">> => <<"0x3">> }],
    ?assertMatch({false, _}, successor_ok(Info, Next#{ <<"attestors">> => Other }, Here)),
    % An operator is not part of what the chains check.
    Moved = [(hd(Set))#{ <<"operator">> => <<"p">> }],
    ?assertEqual(true, successor_ok(Info, Next#{ <<"attestors">> => Moved }, Here)).

follow_file_test() ->
    Dir = <<"/tmp/bridge-follow-test">>,
    _ = file:make_dir(Dir),
    File = <<Dir/binary, "/follow.json">>,
    _ = file:delete(File),
    Cfg = #{ <<"pusd">> => <<"g">>, <<"follow-file">> => File },
    ?assertEqual(<<"g">>, maps:get(<<"pusd">>, load_follow(Cfg))),
    save_follow((load_follow(Cfg))#{ <<"pusd">> => <<"n">> }),
    ?assertEqual(<<"n">>, maps:get(<<"pusd">>, load_follow(Cfg))),
    % A different configured PUSD restarts the walk from there.
    ?assertEqual(<<"h">>, maps:get(<<"pusd">>, load_follow(Cfg#{ <<"pusd">> => <<"h">> }))).

json_value_test() ->
    Info = #{ <<"epoch">> => 2 },
    Text = hb_json:encode(Info),
    ?assertEqual(Info, json_value(Text)),
    ?assertEqual(Info, json_value(Info)),
    ?assertEqual(#{}, json_value(<<"not json">>)),
    ?assertEqual(#{}, json_value(not_found)).

minted_test() ->
    Info = #{ <<"processed">> => #{ <<"base">> => #{ <<"floor">> => 5, <<"above">> => [7, 9] } } },
    ?assert(minted(Info, <<"base">>, 5)),
    ?assert(minted(Info, <<"base">>, 7)),
    ?assertNot(minted(Info, <<"base">>, 6)),
    ?assertNot(minted(Info, <<"sui">>, 1)).

%% Config keys arrive lowercased; the root's ids are not. The ledger is still
%% found, under the root's spelling, and an unregistered one is not.
fast_ledgers_match_lowercased_config_test() ->
    L1 = <<"icWTtN3_yOktTnAQYRAbzU4cuqygSWlJFslxYWJyUlI">>,
    L2 = <<"6GKgqZqsE5V6_CsvCSk4VAcRbqr9bxmiPRsekXaHWwQ">>,
    Spec = #{ <<"node">> => <<"https://hyperbeam.tylerw.ai">> },
    Configured = #{ hb_util:to_lower(L1) => Spec,
        <<"unregistered0000000000000000000000000000000">> => Spec },
    Registered = #{ L1 => #{}, L2 => #{} },
    ?assertEqual(#{ L1 => Spec }, fast_ledgers(Registered, Configured)),
    ?assertEqual(#{ L1 => Spec }, fast_ledgers(Registered, #{ L1 => Spec })).

fast_ledger_credit_plans_test() ->
    Root = <<"root">>, Ledger = <<"ledger">>,
    Deposit = #{ <<"id">> => <<"base:900">>, <<"creditId">> => <<"2">>,
        <<"ledger">> => Ledger, <<"account">> => <<"alice">>,
        <<"quantity">> => <<"10">>, <<"status">> => <<"ready">> },
    ?assertNot(credit_processed(#{ <<"credit">> => #{ <<"floor">> => 1 } }, <<"2">>)),
    [{lane, _, Credit}] = credit_plans(Root, Ledger,
        #{ <<"credit">> => #{ <<"floor">> => 1, <<"above">> => [] } }, [Deposit]),
    ?assertEqual(<<"2">>, maps:get(<<"creditid">>, Credit)),
    ?assertEqual(<<"base:900">>, maps:get(<<"depositid">>, Credit)),
    [{root, _, Ack}] = credit_plans(Root, Ledger,
        #{ <<"credit">> => #{ <<"floor">> => 2, <<"above">> => [] } }, [Deposit]),
    ?assertEqual(<<"Ledger-Credited">>, maps:get(<<"action">>, Ack)),
    % Canonical holder entry uses the same durable root-credit queue as a
    % bridge deposit; the id stays intact for the lane's replay witness.
    Entry = Deposit#{ <<"id">> => <<"entry:alice:1">>,
        <<"kind">> => <<"entry">>, <<"creditId">> => <<"3">> },
    [{lane, _, EntryCredit}] = credit_plans(Root, Ledger,
        #{ <<"credit">> => #{ <<"floor">> => 2, <<"above">> => [] } }, [Entry]),
    ?assertEqual(<<"entry:alice:1">>, maps:get(<<"depositid">>, EntryCredit)),
    ?assertEqual(<<"3">>, maps:get(<<"creditid">>, EntryCredit)),
    ?assertEqual([], credit_plans(Root, Ledger, #{},
        [Deposit#{ <<"status">> => <<"credited">> }])).

fast_ledger_exit_plans_test() ->
    Ledger = <<"ledger">>,
    Exit = #{ <<"id">> => <<"7">>, <<"status">> => <<"pending">>,
        <<"account">> => <<"alice">>, <<"chain">> => <<"base">>,
        <<"token">> => <<"0xt">>, <<"to">> => <<"0xrecipient">>,
        <<"quantity">> => <<"10">> },
    [{root, _, RootVote}] = exit_plans(Ledger, [Exit], []),
    ?assertEqual(<<"Ledger-Exit">>, maps:get(<<"action">>, RootVote)),
    ?assertEqual(<<"7">>, maps:get(<<"exit-id">>, RootVote)),
    ?assertNot(maps:is_key(<<"releasesig">>, RootVote)),
    Receipt = #{ <<"key">> => <<"ledger|7">>, <<"status">> => <<"accepted">>,
        <<"withdrawalId">> => <<"12">> },
    [{lane, _, Accepted}] = exit_plans(Ledger, [Exit], [Receipt]),
    ?assertEqual(<<"12">>, maps:get(<<"withdrawalid">>, Accepted)),
    Rejected = Receipt#{ <<"status">> => <<"rejected">>, <<"error">> => <<"no reserve">> },
    [{lane, _, Rejection}] = exit_plans(Ledger, [Exit], [Rejected]),
    ?assertEqual(<<"no reserve">>, maps:get(<<"error">>, Rejection)),
    ?assertEqual([], exit_plans(Ledger, [Exit#{ <<"status">> => <<"accepted">> }], [])).

fast_ledger_move_plans_test() ->
    Root = <<"root">>, Source = <<"source">>, Destination = <<"destination">>,
    Allowed = #{ Source => #{}, Destination => #{} },
    Move = #{ <<"id">> => <<"7">>, <<"source">> => Source,
        <<"destination">> => Destination, <<"account">> => <<"alice">>,
        <<"quantity">> => <<"10">>, <<"status">> => <<"pending">> },
    [{root, RootKey, RootVote}] = move_root_plans(4, Source, [Move], [], Allowed),
    ?assertEqual(<<"ledger-move-root:source|7">>, RootKey),
    ?assertEqual(<<"Ledger-Move-Root">>, maps:get(<<"action">>, RootVote)),
    ?assertEqual(<<"7">>, maps:get(<<"move-id">>, RootVote)),
    ?assertNot(maps:is_key(<<"attestorepoch">>, RootVote), "the certificate carries the epoch"),
    ?assertEqual([], move_root_plans(4, Source, [Move], [],
        maps:remove(Destination, Allowed))),
    Receipt = #{ <<"key">> => <<"source|7">>, <<"root">> => Root,
        <<"source">> => Source, <<"destination">> => Destination,
        <<"moveId">> => <<"7">>, <<"creditId">> => <<"9">>,
        <<"account">> => <<"alice">>, <<"quantity">> => <<"10">>,
        <<"epoch">> => 4, <<"status">> => <<"accepted">> },
    ?assertEqual([], move_root_plans(4, Source, [Move], [Receipt], Allowed)),
    [{{lane, Destination}, CreditKey, Credit},
     {{lane, Source}, ResultKey, Result}] =
        move_receipt_plans(Root, [Receipt], Allowed),
    ?assertEqual(<<"ledger-move-credit:destination:9">>, CreditKey),
    ?assertEqual(<<"Ledger-Move-Credit">>, maps:get(<<"action">>, Credit)),
    ?assertEqual(<<"4">>, maps:get(<<"attestorepoch">>, Credit)),
    ?assertEqual(<<"ledger-move-result:source:7:accepted">>, ResultKey),
    ?assertEqual(<<"Ledger-Move-Result">>, maps:get(<<"action">>, Result)),
    Rejected = maps:without([<<"creditId">>], Receipt#{
        <<"status">> => <<"rejected">>, <<"error">> => <<"cap">> }),
    [{{lane, Source}, _, Rejection}] = move_receipt_plans(Root, [Rejected], Allowed),
    ?assertEqual(<<"cap">>, maps:get(<<"error">>, Rejection)),
    ?assertEqual([], move_receipt_plans(Root, [Receipt], maps:remove(Source, Allowed))),
    ?assertEqual([], move_receipt_plans(<<"other-root">>, [Receipt], Allowed)).

%% @doc A lane is replicated only for a root decision that needs its
%% evidence: a ready deposit into it, or a pending exit or move it publishes.
%% Finished rows, another lane's deposit, a credited deposit and peer traffic
%% (which never appears in either list) need no replica; an unreadable hint
%% replicates.
lane_needed_test() ->
    L = <<"lane-a">>, Other = <<"lane-b">>,
    Ready = #{<<"ledger">> => L, <<"status">> => <<"ready">>},
    Idle = {ok, [#{<<"id">> => <<"1">>, <<"status">> => <<"accepted">>},
        #{<<"id">> => <<"2">>, <<"status">> => <<"rejected">>}]},
    ?assertNot(lane_needed(L, [], {ok, []}), "no work"),
    ?assertNot(lane_needed(L, [], Idle), "only finished exits and moves"),
    ?assertNot(lane_needed(L, [Ready#{<<"ledger">> => Other}], Idle), "another lane's deposit"),
    ?assertNot(lane_needed(L, [Ready#{<<"status">> => <<"credited">>}], Idle), "a credited deposit"),
    ?assert(lane_needed(L, [Ready], {ok, []}), "enter: a ready deposit"),
    ?assert(lane_needed(L, [], {ok, [#{<<"id">> => <<"3">>, <<"status">> => <<"pending">>}]}),
        "exit or rebalancing move pending"),
    ?assert(lane_needed(L, [], {error, unreadable}), "unreadable hint replicates"),
    ?assertEqual([#{<<"a">> => 1}], lane_rows_value(<<"[{\"a\":1}]">>)),
    ?assertEqual([], lane_rows_value(hb_json:encode(<<"[]">>))),
    ?assertError(_, lane_rows_value(hb_json:decode(<<"{}">>))).

%% @doc The plan for a root sequence is keyed by that sequence alone, so a
%% retry reuses its journal whatever arrived since. Only an advanced verified
%% root sequence creates a new publication journal; move IDs keep a batch that
%% somehow lands twice from settling twice.
root_release_retry_sequence_test() ->
    Root = <<"root">>, Ledger = <<"lane">>, Me = <<"authority">>,
    Registry = #{<<"scheduler">> => Me},
    Move = #{<<"id">> => <<"8">>, <<"root">> => Root, <<"source">> => Ledger,
        <<"destination">> => Root, <<"status">> => <<"pending">>,
        <<"account">> => <<"holder">>, <<"quantity">> => <<"50">>},
    Rows = #{Ledger => #{<<"sequence">> => <<"4">>, <<"epoch">> => 7,
        <<"status">> => <<"executed">>}},
    Plan = root_release_plans(Root, Ledger, Registry, [Move], [], 7, 3, Rows, Me),
    [{root, Key, Tags}] = Plan,
    ?assertEqual(Plan, root_release_plans(Root, Ledger, Registry, [Move], [], 7, 3, Rows, Me)),
    ?assertEqual(<<"5">>, maps:get(<<"rootsequence">>, Tags)),
    ?assertEqual(<<"8:holder:50">>, maps:get(<<"moves">>, Tags)),
    Later = Move#{<<"id">> => <<"9">>},
    [{root, Key, Grown}] = root_release_plans(Root, Ledger, Registry, [Later, Move], [], 7, 3, Rows, Me),
    ?assertEqual(<<"8:holder:50,9:holder:50">>, maps:get(<<"moves">>, Grown)),
    Advanced = Rows#{Ledger := (maps:get(Ledger, Rows))#{<<"sequence">> => <<"5">>}},
    [{root, NewKey, NewTags}] = root_release_plans(Root, Ledger, Registry, [Move], [], 7, 3, Advanced, Me),
    ?assertNotEqual(Key, NewKey),
    ?assertEqual(Tags#{<<"rootsequence">> := <<"6">>}, NewTags),
    ?assertEqual([], root_release_plans(Root, Ledger, Registry, [Move], [], 7, 3, Rows, <<"stranger">>)),
    lists:foreach(fun(Status) ->
        Receipt = #{<<"key">> => <<"lane|8">>, <<"status">> => Status},
        ?assertEqual([], root_release_plans(Root, Ledger, Registry, [Move], [Receipt], 7, 3, Rows, Me))
    end, [<<"accepted">>, <<"rejected">>]).

%% @doc A batch is the longest run of pending exits, lowest id first, whose
%% carrier fits Arweave's 2,048 tag bytes for the current committee.
root_release_batch_fits_carrier_test() ->
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    Root = Id(), Ledger = Id(), Me = Id(),
    Moves = [#{<<"id">> => integer_to_binary(N), <<"root">> => Root, <<"source">> => Ledger,
        <<"destination">> => Root, <<"status">> => <<"pending">>,
        <<"account">> => Id(), <<"quantity">> => <<"123456789">>} || N <- lists:seq(1001, 1040)],
    Rows = #{Ledger => #{<<"sequence">> => <<"99999">>}},
    Batch = fun(Committee) ->
        [{root, _, Tags}] = root_release_plans(Root, Ledger, #{<<"scheduler">> => Me},
            lists:reverse(Moves), [], 2, Committee, Rows, Me),
        Entries = binary:split(maps:get(<<"moves">>, Tags), <<",">>, [global]),
        Operation = #{<<"action">> => <<"Ledger-Release">>, <<"ledger">> => Ledger,
            <<"moves">> => maps:get(<<"moves">>, Tags), <<"attestor-epoch">> => <<"2">>,
            <<"root-sequence">> => <<"100000">>},
        Carrier = 1234 + 66 * (Committee div 2 + 1) + byte_size(hb_json:encode(Operation)),
        ?assert(Carrier =< 2048),
        ?assert(Carrier + 1 + byte_size(hd(Entries)) > 2048),
        ?assertEqual(<<"1001">>, hd(binary:split(hd(Entries), <<":">>))),
        length(Entries)
    end,
    ?assertEqual(9, Batch(3)),
    ?assertEqual(4, Batch(11)).

relay_failure_isolation_test() ->
    St = #{ skipped => #{} },
    St2 = guard(<<"ledger:item">>, St, fun() -> error(broken_item) end),
    ?assert(maps:is_key(<<"ledger:item">>, maps:get(skipped, St2))).

admin_vote_tags_test() ->
    Root = <<"qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo">>,
    Bridge = <<"0x1111111111111111111111111111111111111111">>,
    SuiBridge = <<"0x034401905bebdf8c04f3cd5f04f442a39372c8dc321c29edfb4f9cb30b23ab96">>,
    Solana = dev_bridge_attestor_sign:base58_encode(binary:copy(<<1>>, 32)),
    SolanaToken = dev_bridge_attestor_sign:base58_encode(binary:copy(<<2>>, 32)),
    Cfg = #{ <<"pusd">> => Root,
        <<"base">> => #{ <<"chain-id">> => 8453, <<"contract">> => Bridge },
        <<"solana">> => #{ <<"program">> => Solana },
        <<"sui">> => #{ <<"bridge">> => SuiBridge } },
    Keys = #{ base => binary:copy(<<1>>, 32),
        solana => binary:copy(<<2>>, 32), sui => binary:copy(<<3>>, 32) },
    Proposal = #{ <<"id">> => 8, <<"kind">> => <<"admin">>,
        <<"op">> => <<"add-token">>, <<"priorEpoch">> => 4,
        <<"currentEpoch">> => 4, <<"newEpoch">> => 4, <<"epoch">> => 4,
        <<"admin">> => #{ <<"chain">> => <<"solana">>,
            <<"token">> => SolanaToken, <<"nonces">> => #{ <<"solana">> => 7 } } },
    Add = admin_vote_tags(Proposal, Cfg, Keys),
    ?assertEqual(<<"4">>, maps:get(<<"currentepoch">>, Add)),
    ?assertEqual(<<"4">>, maps:get(<<"newepoch">>, Add)),
    ?assert(maps:is_key(<<"solanasig">>, Add)),
    ?assertNot(maps:is_key(<<"basesig">>, Add)),
    ?assertNot(maps:is_key(<<"suisig">>, Add)),
    % The vote signs exactly the message at the root's frozen nonce.
    Msg = dev_bridge_attestor_sign:solana_admin(Solana, Root, 4, 7, 1, SolanaToken, true),
    ?assertEqual(signature_hex(dev_bridge_attestor_sign:ed25519_sign(Msg, maps:get(solana, Keys))),
        maps:get(<<"solanasig">>, Add)),
    % No nonce, or not a whole number: nothing is signed, and
    % proposal_signatures serves no signature for it.
    NoNonce = Proposal#{ <<"admin">> => #{ <<"chain">> => <<"solana">>, <<"token">> => SolanaToken } },
    ?assertError({bad_admin_nonce, <<"solana">>, none}, admin_vote_tags(NoNonce, Cfg, Keys)),
    ?assertEqual(#{}, proposal_signatures(NoNonce, Cfg, Keys)),
    ?assertError({bad_admin_nonce, <<"solana">>, <<"7">>}, admin_vote_tags(Proposal#{ <<"admin">> =>
        #{ <<"chain">> => <<"solana">>, <<"token">> => SolanaToken,
            <<"nonces">> => #{ <<"solana">> => <<"7">> } } }, Cfg, Keys)),
    % A nonce for another chain does not stand in for the token's own.
    ?assertError({bad_admin_nonce, <<"solana">>, none}, admin_vote_tags(Proposal#{ <<"admin">> =>
        #{ <<"chain">> => <<"solana">>, <<"token">> => SolanaToken,
            <<"nonces">> => #{ <<"base">> => 7 } } }, Cfg, Keys)),
    Unpause = admin_vote_tags(Proposal#{ <<"op">> => <<"unpause">>,
        <<"admin">> => #{ <<"nonces">> => #{ <<"base">> => 1, <<"solana">> => 2, <<"sui">> => 3 } } }, Cfg, Keys),
    ?assert(maps:is_key(<<"basesig">>, Unpause)),
    ?assert(maps:is_key(<<"solanasig">>, Unpause)),
    ?assert(maps:is_key(<<"suisig">>, Unpause)),
    BaseOnly = admin_vote_tags(Proposal#{ <<"op">> => <<"unpause">>,
        <<"admin">> => #{ <<"nonces">> => #{ <<"base">> => 1 } } }, Cfg, Keys),
    ?assert(maps:is_key(<<"basesig">>, BaseOnly)),
    ?assertNot(maps:is_key(<<"solanasig">>, BaseOnly)),
    ?assertNot(maps:is_key(<<"suisig">>, BaseOnly)),
    ?assertError({bad_admin_epochs, 4, 4, 5, 4},
        admin_epoch(Proposal#{ <<"newEpoch">> => 5 })).

l1_unsigned_test() ->
    Process = hb_util:human_id(crypto:strong_rand_bytes(32)),
    TX = l1_unsigned(Process, #{ <<"action">> => <<"Bridge-Sign">>,
        <<"withdrawalid">> => <<"7">> }),
    ?assertEqual(2, TX#tx.format),
    ?assertEqual(0, TX#tx.data_size),
    ?assertEqual(<<>>, TX#tx.data),
    ?assertEqual(<<>>, TX#tx.target),
    ?assertEqual({<<"Assign-To">>, Process},
        lists:keyfind(<<"Assign-To">>, 1, TX#tx.tags)),
    ?assert(lists:member({<<"action">>, <<"Bridge-Sign">>}, TX#tx.tags)).

local_withdrawal_test() ->
    St = #{ namespace => 300 },
    ?assertEqual(<<"7">>, local_withdrawal((300 bsl 32) bor 7, St)),
    ?assertEqual(false, local_withdrawal((299 bsl 32) bor 7, St)).

%% The signature a node posts for a Base withdrawal is the one the contract
%% recovers: the same vector dev_bridge_attestor_sign checks against viem.
withdrawal_signature_base_test() ->
    W = #{ <<"id">> => <<"7">>, <<"chain">> => <<"base">>,
        <<"token">> => <<"0x2222222222222222222222222222222222222222">>,
        <<"to">> => <<"0x3333333333333333333333333333333333333333">>, <<"amount">> => <<"1234567">> },
    Cfg = #{ <<"pusd">> => <<"qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo">>,
        <<"base">> => #{ <<"chain-id">> => 8453,
        <<"contract">> => <<"0x1111111111111111111111111111111111111111">> } },
    ?assertEqual(
        <<"0x7763e686307224e8f0791bd0b59c7ae7bcb4efdb77d903891d2032fc8cb5f129",
          "253a9cc81621497731181da8760a91e117de44990e15dfc8681ce92222ded9861b">>,
        withdrawal_signature(W, 3, Cfg, #{ base => binary:copy(<<1>>, 32) }, 5)).

%%% The AO side on v0.11 ------------------------------------------------------

%% A stand-in PUSD on `lua-patch@1.0': it publishes `bridgeinfo' naming the
%% node as its only attestor, with one open administration vote its operator
%% approved, and records each `Attestor-Vote' as `<proposal>:<committer>;'.
-define(TEST_TOKEN, "0x2222222222222222222222222222222222222222").
-define(TEST_TO, <<"0x3333333333333333333333333333333333333333">>).

fake_pusd(Me, Opts) ->
    Info = hb_json:encode(#{
        <<"epoch">> => 2, <<"namespace">> => 0,
        <<"attestors">> => [#{ <<"ao">> => Me }],
        <<"proposals">> => [#{ <<"id">> => 1, <<"status">> => <<"open">>,
            <<"op">> => <<"pause">>, <<"kind">> => <<"admin">>,
            <<"priorEpoch">> => 2, <<"currentEpoch">> => 2,
            <<"newEpoch">> => 2, <<"epoch">> => 2,
            <<"approvals">> => #{ Me => true },
            <<"votes">> => #{} }]
    }),
    Script = <<
        "Votes = Votes or ''\n"
        "Signs = Signs or ''\n"
        "W = W or {}\n"
        "local function wjson()\n"
        "  local out = {}\n"
        "  for _, w in ipairs(W) do\n"
        "    local sigs = {}\n"
        "    for k, v in pairs(w.sigs) do sigs[#sigs + 1] = '\"' .. k .. '\":\"' .. v .. '\"' end\n"
        "    out[#out + 1] = '{\"id\":\"' .. w.id .. '\",\"chain\":\"base\",\"status\":\"pending\",'\n"
        "      .. '\"token\":\"", ?TEST_TOKEN, "\",\"to\":\"' .. w.to\n"
        "      .. '\",\"amount\":\"' .. w.amount .. '\",\"sigs\":{' .. table.concat(sigs, ',') .. '}}'\n"
        "  end\n"
        "  return '[' .. table.concat(out, ',') .. ']'\n"
        "end\n"
        "function compute(req)\n"
        "  local body = req.body or req\n"
        "  local action = tostring(body.action or '')\n"
        "  local who = ''\n"
        "  for _, c in pairs(body.commitments or {}) do who = tostring(c.committer) end\n"
        "  if action == 'Attestor-Vote' then\n"
        "    Votes = Votes .. tostring(body.proposalid) .. ':' .. who .. ';'\n"
        "  elseif action == 'Redeem' then\n"
        "    W[#W + 1] = { id = tostring(#W + 1), to = tostring(body.to),\n"
        "      amount = tostring(body.amount), sigs = {} }\n"
        "  elseif action == 'Bridge-Sign' then\n"
        "    Signs = Signs .. tostring(body.withdrawalid) .. '=' .. tostring(body.releasesig) .. ';'\n"
        "    for _, w in ipairs(W) do\n"
        "      if w.id == tostring(body.withdrawalid) then w.sigs[who] = tostring(body.releasesig) end\n"
        "    end\n"
        "  end\n"
        "  return { patches = {\n"
        "    { path = '/bridgeinfo', value = [==[", Info/binary, "]==] },\n"
        "    { path = '/withdrawals', value = wjson() },\n"
        "    { path = '/signs', value = Signs },\n"
        "    { path = '/votes', value = Votes } }, results = {} }\n"
        "end\n"
    >>,
    Process = hb_message:commit(#{
        <<"device">> => <<"process@1.0">>,
        <<"type">> => <<"Process">>,
        <<"scheduler-device">> => <<"scheduler@1.0">>,
        <<"execution-device">> => <<"lua-patch@1.0">>,
        <<"module">> => #{ <<"content-type">> => <<"application/lua">>, <<"body">> => Script },
        <<"authority">> => [Me],
        <<"scheduler-location">> => Me
    }, Opts),
    {ok, _} = hb_cache:write(Process, Opts),
    hb_util:human_id(hb_message:id(Process, all, Opts)).

ao_test_opts() ->
    #{
        <<"store">> => hb_test_utils:test_store(hb_store_lmdb),
        <<"priv-wallet">> => ar_wallet:new(),
        <<"port">> => 10000 + rand:uniform(20000),
        <<"hosts-block-internal">> => false
    }.

ao_test_cfg(Pusd, Dir) ->
    _ = file:make_dir(Dir),
    #{ <<"pusd">> => Pusd, <<"keys-file">> => <<Dir/binary, "/keys.json">>,
        <<"state-file">> => <<Dir/binary, "/state.json">>,
        <<"follow-file">> => <<Dir/binary, "/follow.json">> }.

%% One pass against a PUSD: it reads `bridgeinfo', finds itself in the set,
%% and plans ONE Attestor-Apply certificate for the proposal its operator
%% approved. It sends no per-member vote.
vote_reaches_pusd(Cfg0, Opts) ->
    St0 = initial_state(Cfg0, Opts),
    % A first message, so PUSD has computed and published something.
    {ok, _} = send(#{ <<"action">> => <<"Ping">> }, St0),
    {ok, View, _} = view(maps:get(<<"pusd">>, Cfg0), St0),
    ?assertMatch(#{ <<"epoch">> := 2 }, key(<<"bridgeinfo">>, View)),
    St1 = pass(St0),
    ?assertMatch(#{ member := true, last_error := null }, St1),
    ?assertMatch([{<<"apply:1">>, #{<<"action">> := <<"Attestor-Apply">>, <<"proposal-id">> := <<"1">>}}],
        [P || {<<"apply:", _/binary>>, _} = P <- maps:get(committee, St1)]),
    ?assertEqual(<<>>, raw(<<"votes">>, St1)).

%% A plain-string key of the real PUSD, read where it runs.
raw(Key, #{ cfg := Cfg, opts := Opts }) ->
    {ok, Proc} = hb_cache:read(maps:get(<<"pusd">>, Cfg), Opts),
    case hb_ao:resolve(Proc, <<"now/", Key/binary>>, Opts) of
        {ok, V} -> V;
        _ -> <<>>
    end.

%% Signed messages posted to PUSD's scheduler, PUSD read from this node's own
%% replica of it.
pusd_vote_test_() ->
    {timeout, 60, fun() ->
        hb:init(),
        Opts = ao_test_opts(),
        Node = hb_http_server:start_node(Opts),
        Me = hb_util:human_id(ar_wallet:to_address(hb_opts:get(<<"priv-wallet">>, none, Opts))),
        Pusd = fake_pusd(Me, Opts),
        Dir = <<"/tmp/bridge-ao-vote">>,
        _ = os:cmd("rm -rf " ++ binary_to_list(Dir)),
        Cfg = (ao_test_cfg(Pusd, Dir))#{ <<"scheduler-url">> => url(Node),
            <<"replica-dir">> => <<Dir/binary, "/replica">> },
        vote_reaches_pusd(Cfg, Opts)
    end}.

%% The node's `start' hook runs the loop, and its endpoints answer under the
%% new name.
start_hook_test_() ->
    {timeout, 60, fun() ->
        hb:init(),
        Opts = ao_test_opts(),
        Dir = <<"/tmp/bridge-ao-start">>,
        Node = hb_http_server:start_node(Opts#{
            <<"on">> => #{ <<"start">> => #{ <<"device">> => <<"bridge-attestor@1.0">> } },
            <<"bridge">> => (ao_test_cfg(<<"no-such-pusd">>, Dir))#{
                <<"scheduler-url">> => <<"http://127.0.0.1:1">> }
        }),
        try
            % The loop serves its keys once it has made them: `start' only
            % spawns it, so the first GET can beat it.
            {ok, Res} = until_ok(fun() ->
                hb_http:get(Node, <<"/~bridge-attestor@1.0/keys">>, Opts) end, 50),
            Keys = hb_json:decode(hb_maps:get(<<"body">>, Res, Res, Opts)),
            Me = hb_util:human_id(ar_wallet:to_address(hb_opts:get(<<"priv-wallet">>, none, Opts))),
            ?assertMatch(#{ <<"ao">> := Me, <<"base">> := <<"0x", _:40/binary>>,
                <<"sui">> := <<"0x", _:64/binary>> }, Keys),
            {ok, _} = hb_http:get(Node, <<"/~bridge-attestor@1.0/status">>, Opts)
        after
            stop_loop()
        end
    end}.

until_ok(Fun, 0) -> Fun();
until_ok(Fun, N) ->
    case Fun() of
        {ok, _} = Ok -> Ok;
        _ -> timer:sleep(200), until_ok(Fun, N - 1)
    end.

stop_loop() ->
    case hb_name:lookup(?NAME) of
        Pid when is_pid(Pid) -> hb_name:unregister(?NAME), stop_and_wait(Pid);
        _ -> ok
    end.

%%% Hardening -----------------------------------------------------------------

%% `start' is reachable over HTTP, so it takes its configuration from the
%% node's own options, never from the request: a request cannot start a loop
%% or make a keys file at a path it chose.
start_ignores_request_config_test() ->
    stop_loop(),
    Dir = <<"/tmp/bridge-start-req">>,
    _ = file:make_dir(Dir),
    File = <<Dir/binary, "/keys.json">>,
    _ = file:delete(File),
    Body = #{ <<"bridge">> => #{ <<"pusd">> => <<"p">>, <<"keys-file">> => File } },
    {ok, #{ <<"body">> := Body }} =
        start(#{}, #{ <<"body">> => Body }, #{ <<"only">> => local }),
    timer:sleep(500),
    Running = hb_name:lookup(?NAME),
    stop_loop(),
    ?assertNot(is_pid(Running)),
    ?assertEqual({error, enoent}, file:read_file_info(File)).

%% One chain raising (here Base, with no `rpc') fails that chain alone: the
%% others still scan, and its cursor stays where it was.
scan_isolates_a_crashing_chain_test() ->
    Cursors = #{ <<"base">> => 7 },
    ?assertEqual({[], Cursors}, scan(#{ <<"base">> => #{} }, Cursors, #{})),
    ?assertEqual({[], Cursors},
        scan(#{ <<"base">> => #{ <<"rpc">> => 1 } }, Cursors, #{})).

%% A failed pass shows and logs no URL (RPC URLs carry API keys) and no
%% call arguments, only class, reason and where.
failure_hides_urls_and_args_test() ->
    Url = <<"https://base-mainnet.g.alchemy.com/v2/SECRET">>,
    T = [{maps, get, [<<"pusd">>, #{ <<"rpc">> => Url }], []},
        {?MODULE, pass, 1, [{file, "dev_bridge_attestor.erl"}, {line, 211}]}],
    {Shown, Logged} = failure(error, {badmatch, {error, {post_json, Url, x}}}, T),
    Text = iolist_to_binary([Shown, io_lib:format("~p", [Logged])]),
    ?assertEqual(nomatch, binary:match(Text, <<"SECRET">>)),
    ?assertNotEqual(nomatch, binary:match(Text, <<"base-mainnet.g.alchemy.com">>)),
    ?assertNotEqual(nomatch, binary:match(Text, <<"211">>)).

%% A withdrawal PUSD publishes that cannot be signed (a bad `to', a chain this
%% node does not run) is skipped and reported; the rest still sign.
malformed_withdrawal_is_skipped_test() ->
    W = fun(Id, Chain, To) -> #{ <<"id">> => Id, <<"chain">> => Chain,
        <<"status">> => <<"pending">>, <<"amount">> => <<"1">>, <<"to">> => To,
        <<"token">> => <<"0x2222222222222222222222222222222222222222">> } end,
    St = #{ me => <<"me">>, namespace => 0, sent => #{}, skipped => #{},
        keys => #{ base => binary:copy(<<1>>, 32) },
        cfg => #{ <<"pusd">> => <<"qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo">>, <<"base">> => #{ <<"chain-id">> => 8453,
            <<"contract">> => <<"0x1111111111111111111111111111111111111111">> } } },
    Good = W(<<"11">>, <<"base">>, <<"0x3333333333333333333333333333333333333333">>),
    St1 = chain_signatures(#{}, [W(<<"9">>, <<"base">>, <<"0xnot-an-address">>),
        W(<<"10">>, <<"eth">>, <<"0x3333333333333333333333333333333333333333">>), not_a_map, Good], 0, St),
    % Only the withdrawal this node can sign is served; the rest are skipped.
    ?assertEqual([<<"11">>], maps:keys(maps:get(withdrawal, maps:get(chain_sigs, St1)))),
    ?assertMatch({ok, #{<<"signer">> := <<"me">>, <<"withdrawal">> := <<"11">>, <<"sig">> := <<"0x", _/binary>>}},
        chain_sig_answer(withdrawal, <<"11">>, St1)),
    % Nothing is signed for a request: an id the pass did not sign is unknown,
    % whatever the requester claims about it.
    ?assertEqual({error, not_found}, chain_sig_answer(withdrawal, <<"9">>, St1)),
    ?assertEqual({error, not_found}, chain_sig_answer(withdrawal, <<"12">>, St1)),
    ?assertEqual({error, not_found}, chain_sig_answer(proposal, <<"11">>, St1)),
    ?assertEqual({error, not_found}, chain_sig_answer(withdrawal, <<"11">>, St)),
    % The endpoint answers from the pass's published row, with no loop
    % running: a request can neither queue behind a pass nor make one sign.
    undefined = hb_name:lookup(?NAME),
    Parent = self(),
    Owner = spawn(fun() -> publish_chain_sigs(St1), Parent ! served, receive stop -> ok end end),
    receive served -> ok after 2000 -> error(not_served) end,
    try
        ?assertMatch({ok, _}, chain_sig(#{}, #{ <<"withdrawal">> => <<"11">> }, #{})),
        ?assertMatch({error, #{ <<"status">> := 404 }}, chain_sig(#{}, #{ <<"withdrawal">> => <<"9">> }, #{})),
        ?assertMatch({error, #{ <<"status">> := 400 }},
            chain_sig(#{}, #{ <<"withdrawal">> => <<"11">>, <<"proposal">> => <<"1">> }, #{}))
    after stop_and_wait(Owner)
    end.

%% A key file holds the BLS secret beside the chain secrets, owner-only, and
%% no endpoint answer carries a secret. A key file from before the BLS key
%% gains one, once; a partial BLS entry is refused rather than replaced.
bls_key_file_test() ->
    Dir = <<"/tmp/bls-keys-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>>,
    ok = file:make_dir(Dir),
    File = <<Dir/binary, "/keys.json">>,
    K = load_keys(File),
    {Secret, Public} = maps:get(bls, K),
    ?assertEqual(K, load_keys(File)),
    {ok, Info} = file:read_file_info(File),
    ?assertEqual(8#600, element(8, Info) band 8#777),
    Me = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Public0x = public_keys(#{ me => Me, keys => K }),
    ?assertEqual(<<"0x", (dev_bridge_attestor_sign:hex(Public))/binary>>, maps:get(<<"bls">>, Public0x)),
    Answer = hb_json:encode(Public0x),
    ?assertEqual(nomatch, binary:match(Answer, dev_bridge_attestor_sign:hex(Secret))),
    ?assertEqual(nomatch, binary:match(Answer, dev_bridge_attestor_sign:hex(maps:get(base, K)))),
    % The registration proof verifies at the root's possession check.
    ?assertMatch({ok, _}, hb_ao:resolve(#{<<"device">> => <<"bridge-root@1.0">>},
        #{<<"path">> => <<"possession">>, <<"ao">> => Me, <<"bls">> => maps:get(<<"bls">>, Public0x),
            <<"pop">> => maps:get(<<"blsPop">>, Public0x)}, #{})),
    Old = <<Dir/binary, "/old.json">>,
    ok = file:write_file(Old, hb_json:encode(#{<<"base">> => dev_bridge_attestor_sign:hex(maps:get(base, K)),
        <<"solana">> => dev_bridge_attestor_sign:hex(maps:get(solana, K)),
        <<"sui">> => dev_bridge_attestor_sign:hex(maps:get(sui, K))})),
    Upgraded = load_keys(Old),
    ?assertEqual(maps:get(base, K), maps:get(base, Upgraded)),
    ?assertEqual(Upgraded, load_keys(Old)),
    Partial = <<Dir/binary, "/partial.json">>,
    ok = file:write_file(Partial, hb_json:encode(#{<<"base">> => <<"01">>, <<"solana">> => <<"01">>,
        <<"sui">> => <<"01">>, <<"bls">> => dev_bridge_attestor_sign:hex(Secret)})),
    ?assertError(bls_key_file_is_partial, load_keys(Partial)).

%%% The replica: what is signed comes from this node's own PUSD ------------------

%% A wallet's message, scheduled on PUSD where it runs.
schedule_as(Wallet, Tags, Pusd, Opts) ->
    Signed = hb_message:commit(Tags#{ <<"target">> => Pusd },
        Opts#{ <<"priv-wallet">> => Wallet }, <<"httpsig@1.0">>),
    {ok, _} = hb_cache:write(Signed, Opts),
    {ok, Proc} = hb_cache:read(Pusd, Opts),
    {ok, _} = hb_ao:resolve({as, <<"process@1.0">>, Proc},
        #{ <<"path">> => <<"schedule">>, <<"method">> => <<"POST">>, <<"body">> => Signed }, Opts).

%% A scheduler node running PUSD, whose HTTP replies pass through `Hostile'
%% first (identity for an honest node), and an attestor that reads it as its
%% `scheduler-url'. PUSD holds one pending Base withdrawal: 5 to TEST_TO.
replica_setup(Name, MakeHostile) ->
    hb:init(),
    Opts = ao_test_opts(),
    Hostile = MakeHostile(hb_opts:get(<<"priv-wallet">>, none, Opts)),
    Me = hb_util:human_id(ar_wallet:to_address(hb_opts:get(<<"priv-wallet">>, none, Opts))),
    Pusd = fake_pusd(Me, Opts),
    Hook = fun(_, HookReq = #{ <<"request">> := Req, <<"body">> := Body }, _) ->
        Path = hb_util:bin(hb_maps:get(<<"path">>, Req, <<>>, #{})),
        {ok, HookReq#{ <<"body">> => Hostile(Path, Body) }}
    end,
    Node = hb_http_server:start_node(Opts#{
        <<"on">> => #{ <<"response">> => #{ <<"device">> => #{ <<"response">> => Hook } } } }),
    Dir = <<"/tmp/bridge-replica-", Name/binary>>,
    _ = os:cmd("rm -rf " ++ binary_to_list(Dir)),
    Cfg = (ao_test_cfg(Pusd, Dir))#{
        <<"scheduler-url">> => url(Node),
        <<"replica-dir">> => <<Dir/binary, "/replica">>,
        <<"base">> => #{ <<"rpc">> => <<"http://127.0.0.1:1">>, <<"chain-id">> => 8453,
            <<"contract">> => <<"0x1111111111111111111111111111111111111111">> } },
    St = initial_state(Cfg, Opts),
    {ok, _} = send(#{ <<"action">> => <<"Ping">> }, St),
    schedule_as(ar_wallet:new(), #{ <<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
        <<"amount">> => <<"5">> }, Pusd, Opts),
    St.

url(Node) -> hb_util:bin(string:trim(hb_util:list(Node), trailing, "/")).

honest(_Wallet) -> fun(_Path, Body) -> Body end.

%% The release signatures this node serves from chain-sig, as `<id>=<sig>;'.
signs(St) ->
    Map = maps:get(withdrawal, maps:get(chain_sigs, St, #{}), #{}),
    iolist_to_binary([[Id, "=", Sig, ";"] || {Id, Sig} <- lists:sort(maps:to_list(Map))]).

%% The signature this node owes PUSD's real withdrawal 1.
true_signature(St = #{ cfg := Cfg, keys := Keys }) ->
    withdrawal_signature(#{ <<"id">> => <<"1">>, <<"chain">> => <<"base">>,
        <<"token">> => <<?TEST_TOKEN>>, <<"to">> => ?TEST_TO, <<"amount">> => <<"5">> },
        2, Cfg, Keys, maps:get(namespace, St)).

replica_signs_its_own_withdrawal_test_() ->
    {timeout, 120, fun() ->
        St = replica_setup(<<"honest">>, fun honest/1),
        St1 = pass(St),
        ?assertMatch(#{ member := true, last_error := null }, St1),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% A replica far behind is brought forward a slice at a time, and no slice
%% after the first starts once its deadline has passed; the pass that cut it
%% short acts on what it has, and the next picks up there. Before, one call
%% replayed the whole schedule however long that took: after the efbce1663
%% restart (2026-11-16) every node's attestor spent an hour replaying a fast
%% ledger from slot 0 inside one pass, and passed nothing meanwhile.
replica_catches_up_in_slices_test_() ->
    {timeout, 120, fun() ->
        St = #{ cfg := Cfg, opts := Opts } = replica_setup(<<"slices">>, fun honest/1),
        Pusd = maps:get(<<"pusd">>, Cfg),
        Url = maps:get(<<"scheduler-url">>, Cfg),
        Passed = erlang:monotonic_time(millisecond) - 1,
        Args = #{ opts => Opts, dir => maps:get(<<"replica-dir">>, Cfg),
            slice => 1, deadline => Passed },
        Info = fun(A) -> {ok, _, _, I} = lib_bridge_replica:view(Pusd, Url, A), I end,
        ?assertMatch(#{ slot := 0, stopped := <<"catching up", _/binary>> }, Info(Args)),
        ?assertMatch(#{ slot := 1, stopped := <<"catching up", _/binary>> }, Info(Args)),
        #{ slot := Head, stopped := null } = Info(Args#{ deadline => infinity }),
        % Caught up, a deadline that has passed cuts nothing short.
        ?assertEqual(#{ slot => Head, head => Head, stopped => null }, Info(Args)),
        St1 = pass(St),
        ?assertMatch(#{ member := true, last_error := null }, St1),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% The node running PUSD publishes a withdrawal list of its own making:
%% withdrawal 1 redirected and enlarged, and a 7 that PUSD never made. The
%% attestor signs only what its own replica holds: the real 1.
hostile_withdrawal_list_is_not_signed_test_() ->
    {timeout, 120, fun() ->
        Fake = hb_json:encode([
            #{ <<"id">> => <<"1">>, <<"chain">> => <<"base">>, <<"status">> => <<"pending">>,
                <<"token">> => <<?TEST_TOKEN>>, <<"amount">> => <<"999">>, <<"sigs">> => #{},
                <<"to">> => <<"0x4444444444444444444444444444444444444444">> },
            #{ <<"id">> => <<"7">>, <<"chain">> => <<"base">>, <<"status">> => <<"pending">>,
                <<"token">> => <<?TEST_TOKEN>>, <<"amount">> => <<"999">>, <<"sigs">> => #{},
                <<"to">> => <<"0x4444444444444444444444444444444444444444">> }]),
        Lie = fun(Path, Body) ->
            case binary:match(Path, <<"withdrawals">>) of
                nomatch -> Body;
                _ -> Fake
            end
        end,
        St = replica_setup(<<"list">>, fun(_) -> Lie end),
        St1 = pass(St),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% Rewrite the Redeem's assignment in every schedule the node serves.
tamper_redeem(Fun) ->
    fun(Path, Body) ->
        case binary:match(Path, <<"schedule">>) of
            nomatch -> Body;
            _ ->
                Opts = #{ <<"hashpath">> => ignore },
                Loaded = hb_cache:ensure_all_loaded(Body, Opts),
                As = hb_maps:get(<<"assignments">>, Loaded, #{}, Opts),
                Loaded#{ <<"assignments">> => maps:map(
                    fun(_, A) when is_map(A) ->
                            case hb_maps:get(<<"action">>, hb_maps:get(<<"body">>, A, #{}, Opts), none, Opts) of
                                <<"Redeem">> -> Fun(A);
                                _ -> A
                            end;
                       (_, A) -> A
                    end, As) }
        end
    end.

%% A schedule whose assignment no longer carries the scheduler's signature:
%% the replica halts there and nothing is signed, not even the real 1.
bad_scheduler_signature_halts_replica_test_() ->
    {timeout, 120, fun() ->
        St = replica_setup(<<"badsig">>,
            fun(_) -> tamper_redeem(fun(A) -> A#{ <<"timestamp">> => 1 } end) end),
        St1 = pass(St),
        ?assertEqual(<<>>, signs(St1)),
        ?assertMatch(#{ stopped := <<"assignment not signed by the scheduler", _/binary>> },
            maps:get(replica, St1))
    end}.

%% A compromised scheduler re-signs an assignment whose message it altered:
%% the message's own signature fails, and nothing is signed.
forged_message_halts_replica_test_() ->
    {timeout, 120, fun() ->
        Forge = fun(Wallet) -> fun(A) ->
            Body = hb_maps:get(<<"body">>, A, #{}, #{}),
            Unsigned = maps:without([<<"commitments">>], A),
            hb_message:commit(Unsigned#{ <<"body">> => Body#{ <<"amount">> => <<"999">> } },
                #{ <<"priv-wallet">> => Wallet })
        end end,
        St = replica_setup(<<"forged">>, fun(W) -> tamper_redeem(Forge(W)) end),
        St1 = pass(St),
        ?assertEqual(<<>>, signs(St1)),
        ?assertMatch(#{ stopped := <<"message signature does not verify", _/binary>> },
            maps:get(replica, St1))
    end}.


%%% Only what was verified is used --------------------------------------------

%% Rewrite every served schedule: each assignment through `Fun(Slot, A)'
%% (a list of assignments to serve in its place), then all of them re-signed
%% by `Wallet' in slot order, the chain carried over the new signatures.
reschedule(Wallet, Fun) ->
    fun(Path, Body) ->
        case binary:match(Path, <<"schedule">>) of
            nomatch -> Body;
            _ ->
                Opts = #{ <<"hashpath">> => ignore },
                Loaded = hb_cache:ensure_all_loaded(Body, Opts),
                As = hb_maps:get(<<"assignments">>, Loaded, #{}, Opts),
                Sorted = [A || {N, A} <- lists:keysort(1,
                    [{catch hb_util:int(K), V} || {K, V} <- maps:to_list(As), is_map(V)]), is_integer(N)],
                case Sorted of [] -> Body; _ ->
                Served = lists:append([Fun(A) || A <- Sorted]),
                First = hb_util:int(hb_maps:get(<<"slot">>, hd(Sorted), 0, Opts)),
                Chain0 = hb_maps:get(<<"base-hashpath">>, hd(Sorted), <<>>, Opts),
                {Signed, _} = lists:foldl(
                    fun(A, {Acc, {N, Chain}}) ->
                        S = hb_message:commit(
                            (maps:without([<<"commitments">>], A))#{
                                <<"slot">> => N, <<"base-hashpath">> => Chain },
                            #{ <<"priv-wallet">> => Wallet }),
                        Next = hb_path:hashpath(Chain, hb_message:id(S, all, #{}),
                            hb_path:hashpath_alg(#{}, #{}), #{}),
                        {Acc#{ integer_to_binary(N) => S }, {N + 1, Next}}
                    end, {#{}, {First, Chain0}}, Served),
                Loaded#{ <<"assignments">> => Signed }
                end
        end
    end.

redeem(A) ->
    hb_maps:get(<<"action">>, hb_maps:get(<<"body">>, A, #{}, #{}), none, #{}) =:= <<"Redeem">>.

%% A server without PUSD's scheduler key names itself PUSD's scheduler in the
%% process it serves, and serves a schedule it signed, the Redeem in it twice.
%% The process's own signature does not cover that: nothing is accepted, and
%% the withdrawal it invented (2) is not signed.
forged_process_is_not_used_test_() ->
    {timeout, 120, fun() ->
        Hostile = ar_wallet:new(),
        HostileAddr = hb_util:human_id(ar_wallet:to_address(Hostile)),
        Twice = reschedule(Hostile, fun(A) ->
            case redeem(A) of true -> [A, A]; false -> [A] end end),
        St = replica_setup(<<"forged-process">>, fun(_) ->
            fun(Path, Body) ->
                case is_map(Body) andalso hb_maps:get(<<"type">>, Body, none, #{}) of
                    <<"Process">> -> Body#{ <<"scheduler-location">> => HostileAddr };
                    _ -> Twice(Path, Body)
                end
            end
        end),
        St1 = pass(St),
        ?assertEqual(nomatch, binary:match(signs(St1), <<"2=">>)),
        ?assertEqual(<<>>, signs(St1))
    end}.

%% A server adds a commitment of its own to an assignment. Only PUSD's
%% scheduler's signature is used, so the chain carries on past it.
added_commitment_is_not_used_test_() ->
    {timeout, 120, fun() ->
        Stranger = ar_wallet:new(),
        Add = fun(Path, Body) ->
            case binary:match(Path, <<"schedule">>) of
                nomatch -> Body;
                _ ->
                    Opts = #{ <<"hashpath">> => ignore },
                    Loaded = hb_cache:ensure_all_loaded(Body, Opts),
                    As = hb_maps:get(<<"assignments">>, Loaded, #{}, Opts),
                    Loaded#{ <<"assignments">> => maps:map(
                        fun(<<"0">>, A) -> hb_message:commit(A, #{ <<"priv-wallet">> => Stranger });
                           (_, A) -> A
                        end, As) }
            end
        end,
        St = replica_setup(<<"added-commitment">>, fun(_) -> Add end),
        St1 = pass(St),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% State another computation on this node left in the shared hot cache under
%% PUSD's ID is not the replica's: it computes PUSD itself.
hot_cache_is_not_read_test_() ->
    {timeout, 120, fun() ->
        St = #{ cfg := Cfg, me := Me } = replica_setup(<<"hot-cache">>, fun honest/1),
        Pusd = maps:get(<<"pusd">>, Cfg),
        Table = lib_process_cache_hot,
        case ets:whereis(Table) of
            undefined ->
                Self = self(),
                spawn(fun() -> ets:new(Table, [named_table, public, ordered_set]),
                    Self ! table, receive after infinity -> ok end end),
                receive table -> ok end;
            _ -> ok
        end,
        Fake = #{
            <<"bridgeinfo">> => hb_json:encode(#{ <<"attestors">> => [#{ <<"ao">> => Me }],
                <<"namespace">> => 0, <<"epoch">> => 2 }),
            <<"withdrawals">> => hb_json:encode([#{ <<"id">> => <<"9">>, <<"chain">> => <<"base">>,
                <<"status">> => <<"pending">>, <<"token">> => <<?TEST_TOKEN>>, <<"amount">> => <<"999">>,
                <<"sigs">> => #{}, <<"to">> => <<"0x4444444444444444444444444444444444444444">> }])
        },
        [ets:insert(Table, {{Pusd, Slot}, Fake}) || Slot <- [0, 1]],
        St1 = try pass(St) after [ets:delete(Table, {Pusd, Slot}) || Slot <- [0, 1]] end,
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% Replace the Redeem's message with `Make()' and re-sign the assignment as
%% PUSD's (compromised) scheduler, keeping its slot and chain.
replace_redeem(Wallet, Make) ->
    tamper_redeem(fun(A) ->
        Orig = hb_maps:get(<<"body">>, A, #{}, #{}),
        hb_message:commit((maps:without([<<"commitments">>], A))#{ <<"body">> => Make(Orig) },
            #{ <<"priv-wallet">> => Wallet })
    end).

%% A genuinely signed Redeem addressed to another process, scheduled on PUSD:
%% it is not PUSD's message, and nothing is signed.
message_for_another_process_is_not_used_test_() ->
    {timeout, 120, fun() ->
        Other = hb_util:human_id(crypto:strong_rand_bytes(32)),
        Make = fun(_Orig) ->
            hb_message:commit(#{ <<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
                <<"amount">> => <<"5">>, <<"target">> => Other },
                #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>)
        end,
        St = replica_setup(<<"other-target">>, fun(W) -> replace_redeem(W, Make) end),
        St1 = pass(St),
        ?assertEqual(<<>>, signs(St1)),
        ?assertMatch(#{ stopped := <<"message is for another process", _/binary>> },
            maps:get(replica, St1))
    end}.

%% A signed message without a `target', scheduled on PUSD: the honest
%% scheduler takes the process from the path, so any wallet can send one. The
%% assignment says the slot is PUSD's; the replica goes on past it, and the
%% Redeem it carries is signed. Only a provenance failure stops a replica.
message_without_target_is_pusds_test_() ->
    {timeout, 120, fun() ->
        Make = fun(_Orig) ->
            hb_message:commit(#{ <<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
                <<"amount">> => <<"5">> },
                #{ <<"priv-wallet">> => ar_wallet:new() }, <<"httpsig@1.0">>)
        end,
        St = replica_setup(<<"no-target">>, fun(W) -> replace_redeem(W, Make) end),
        St1 = pass(St),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% A signed Assign-To authorizes the root even without a native TX target.
message_with_assign_to_is_pusds_test_() ->
    {timeout, 120, fun() ->
        Make = fun(Orig) ->
            hb_message:commit(#{<<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
                <<"amount">> => <<"5">>,
                <<"assign-to">> => hb_maps:get(<<"target">>, Orig, #{})},
                #{<<"priv-wallet">> => ar_wallet:new()}, <<"httpsig@1.0">>)
        end,
        St = replica_setup(<<"assign-to">>, fun(W) -> replace_redeem(W, Make) end),
        St1 = pass(St),
        ?assertEqual(<<"1=", (true_signature(St1))/binary, ";">>, signs(St1))
    end}.

%% An hmac names whoever it claims to: a message whose only commitment is an
%% hmac carrying a committer is unsigned, and nothing is signed.
hmac_is_not_a_signature_test_() ->
    {timeout, 120, fun() ->
        Claimed = hb_committer:uri(hb_util:human_id(ar_wallet:to_address(ar_wallet:new()))),
        Make = fun(Orig) ->
            Pusd = hb_maps:get(<<"target">>, Orig, none, #{}),
            M = hb_message:commit(#{ <<"action">> => <<"Redeem">>, <<"to">> => ?TEST_TO,
                <<"amount">> => <<"5">>, <<"target">> => Pusd }, #{}, #{ <<"type">> => <<"unsigned">> }),
            M#{ <<"commitments">> => maps:map(fun(_, C) -> C#{ <<"committer">> => Claimed } end,
                maps:get(<<"commitments">>, M)) }
        end,
        St = replica_setup(<<"hmac">>, fun(W) -> replace_redeem(W, Make) end),
        St1 = pass(St),
        ?assertEqual(<<>>, signs(St1))
    end}.

%% A cursor that cannot be read means starting over from what verifies, not a
%% crash.
unreadable_cursor_starts_over_test_() ->
    {timeout, 120, fun() ->
        St = #{ cfg := Cfg } = replica_setup(<<"cursor">>, fun honest/1),
        _ = pass(St),
        Cursor = <<(maps:get(<<"replica-dir">>, Cfg))/binary, "/", (maps:get(<<"pusd">>, Cfg))/binary,
            ".cursor.json">>,
        ok = file:write_file(Cursor, <<"not json">>),
        St2 = pass(St),
        ?assertMatch(#{ member := true, last_error := null }, St2)
    end}.

%% A replica's computed store holds every slot's state, the work of the build
%% that computed it. The prod root's replicas computed its two Attestor-Approve
%% slots on a build that refused them, and kept that result across the
%% upgrade that fixed it: no node ever saw the approvals, so none authored the
%% Attestor-Apply. A cursor another build wrote drops the computed store, and
%% only it: the assignments it verified are kept, so the replica recomputes
%% from them and fetches nothing again (an upgrade used to replay every root
%% slot from the network, for hours). A cursor from before the two stores
%% drops both and replays; this build's own keeps everything.
replica_of_another_build_recomputes_test_() ->
    {timeout, 120, fun() ->
        St = #{ cfg := Cfg, opts := Opts } = replica_setup(<<"build">>, fun honest/1),
        ?assertMatch(#{ member := true, last_error := null }, pass(St)),
        Pusd = maps:get(<<"pusd">>, Cfg),
        Dir = maps:get(<<"replica-dir">>, Cfg),
        Base = <<Dir/binary, "/", Pusd/binary>>,
        Cursor = <<Base/binary, ".cursor.json">>,
        Store = fun(Name) -> #{ <<"store">> => [#{ <<"store-module">> => hb_store_lmdb,
            <<"name">> => Name }] } end,
        Verified = Store(Base),
        Computed = Store(<<Base/binary, ".computed">>),
        {ok, Bin} = file:read_file(Cursor),
        Written = #{ <<"build">> := _, <<"slot">> := Head, <<"computed">> := Head } =
            hb_json:decode(Bin),
        Cached = fun(S) ->
            {ok, Id} = hb_cache:write(#{ <<"computed">> => hb_util:encode(crypto:strong_rand_bytes(8)) }, S),
            Id
        end,
        Kept = Cached(Computed),
        ?assertMatch(#{ member := true, last_error := null }, pass(St)),
        ?assertMatch({ok, _}, hb_cache:read(Kept, Computed)),
        % Another build: the computed store goes, the verified slots stay,
        % and the replica stands at its slot with nothing computed yet.
        Stale = Cached(Computed),
        Assignment = Cached(Verified),
        ok = file:write_file(Cursor, hb_json:encode(Written#{ <<"build">> => <<"another@1">> })),
        R = lib_bridge_replica:load(Pusd, maps:get(<<"scheduler-url">>, Cfg), Opts, Dir),
        ?assertMatch(#{ slot := Head, computed := -1 }, R),
        ?assertEqual({error, not_found}, hb_cache:read(Stale, Computed)),
        ?assertMatch({ok, _}, hb_cache:read(Assignment, Verified)),
        ?assertMatch(#{ member := true, last_error := null, replica := #{ stopped := null } },
            pass(St)),
        {ok, Rewritten} = file:read_file(Cursor),
        ?assertEqual(Written, hb_json:decode(Rewritten)),
        % A cursor from before the two stores: both go, and it replays.
        ok = file:write_file(Cursor, hb_json:encode(maps:remove(<<"layout">>, Written))),
        ?assertMatch(#{ member := true, last_error := null }, pass(St)),
        ?assertEqual({error, not_found}, hb_cache:read(Assignment, Verified)),
        {ok, Replayed} = file:read_file(Cursor),
        ?assertEqual(Written, hb_json:decode(Replayed))
    end}.

%% A ~200-slot root, the size of prod's on 2026-11-16, caught up from nothing
%% and recomputed after a build change, each in seconds: no slice replays
%% the slots before it (`process-snapshot-target'), and the recompute reads
%% the assignments it kept.
replica_catches_up_in_seconds_test_() ->
    {timeout, 300, fun() ->
        #{ cfg := Cfg, opts := Opts } = replica_setup(<<"speed">>, fun honest/1),
        Pusd = maps:get(<<"pusd">>, Cfg),
        Url = maps:get(<<"scheduler-url">>, Cfg),
        Dir = maps:get(<<"replica-dir">>, Cfg),
        Wallet = ar_wallet:new(),
        lists:foreach(fun(N) ->
            schedule_as(Wallet, #{ <<"action">> => <<"Ping">>,
                <<"n">> => integer_to_binary(N) }, Pusd, Opts)
        end, lists:seq(1, 200)),
        Args = #{ opts => Opts, dir => Dir },
        Timed = fun() ->
            T0 = erlang:monotonic_time(millisecond),
            {ok, _, _, Info} = lib_bridge_replica:view(Pusd, Url, Args),
            {erlang:monotonic_time(millisecond) - T0, Info}
        end,
        {Fresh, #{ slot := Head, head := Head, stopped := null }} = Timed(),
        ?assert(Head >= 200),
        Cursor = <<Dir/binary, "/", Pusd/binary, ".cursor.json">>,
        {ok, Bin} = file:read_file(Cursor),
        ok = file:write_file(Cursor,
            hb_json:encode((hb_json:decode(Bin))#{ <<"build">> => <<"another@1">> })),
        {Recomputed, #{ slot := Head, stopped := null }} = Timed(),
        ?debugFmt("~p slots: caught up in ~p ms, recomputed in ~p ms",
            [Head, Fresh, Recomputed]),
        ?assert(Fresh < 30000),
        ?assert(Recomputed < 15000)
    end}.

%% A root view that is not at the root's head is endorsed for nobody, and this
%% member publishes nothing from it.
behind_the_head_endorses_and_publishes_nothing_test() ->
    Behind = #{ slot => 7, head => 207, stopped => <<"catching up to the canonical ",
        "Arweave schedule: slot 7 of 207">> },
    ?assertEqual({error, <<"Verified root state is still catching up">>},
        endorse(#{}, {#{}, #{}}, Behind, #{})),
    St = #{ cfg => #{}, sent => #{}, replica => Behind },
    St1 = start_root_publication(<<"root-cert:2:mint:base:2">>, #{}, St),
    ?assertEqual(#{}, maps:get(root_publications, St1, #{})),
    ?assertEqual([<<"root-cert:2:mint:base:2">>], maps:get(planned, St1)).

%% An Attestor-Apply's author is one of the members whose operators approved
%% it, the same on every member, so it never falls to the member that does
%% not plan it.
apply_author_is_an_approver_test() ->
    [A, B, C] = [hb_util:human_id(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, 3)],
    lists:foreach(fun(N) ->
        Id = integer_to_binary(N),
        Info = #{ <<"attestors">> => [#{ <<"ao">> => X } || X <- [A, B, C]],
            <<"proposals">> => [#{ <<"id">> => N, <<"approvals">> => #{ A => true, C => true } }] },
        Key = <<"root-cert:2:apply:", Id/binary>>,
        Tags = #{ <<"action">> => <<"Attestor-Apply">>, <<"proposal-id">> => Id },
        Authors = [Me || {I, Me} <- [{0, A}, {1, B}, {2, C}],
            author(Key, Tags, #{ me => Me, index => I, root_certificate_info => Info })],
        ?assertEqual(1, length(Authors)),
        ?assertNotEqual([B], Authors)
    end, lists:seq(1, 50)).

%% Every due record this member authors is in flight after one pass, each
%% once: a second pass starts none of them again.
every_due_record_in_flight_test() ->
    Me = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Plans = [{<<"ledger-move-root:L|", (integer_to_binary(N))/binary>>,
        #{ <<"action">> => <<"Ledger-Move-Root">>, <<"move-id">> => integer_to_binary(N) }}
        || N <- lists:seq(1, 20)],
    St = #{ cfg => #{}, sent => #{}, replica => #{ stopped => null }, me => Me, index => 0,
        root_certificate_info => #{ <<"attestors">> => [#{ <<"ao">> => Me }] },
        committee => Plans },
    St1 = committee_certificate(2, St),
    ?assertEqual(20, map_size(maps:get(root_publications, St1))),
    St2 = committee_certificate(2, St1),
    ?assertEqual(maps:get(root_publications, St1), maps:get(root_publications, St2)),
    % The workers fail (no root is configured); each answers for itself.
    [receive {root_publication_done, Pid, _} -> ok after 5000 -> error(no_answer) end
        || {_, {Pid, _}} <- maps:to_list(maps:get(root_publications, St1))].

%% Each record has one author among the members, the same on every member.
one_author_per_record_test() ->
    Info = #{ <<"attestors">> => [#{}, #{}, #{}] },
    lists:foreach(fun(N) ->
        Key = <<"root-cert:2:mint:base:", (integer_to_binary(N))/binary>>,
        Authors = [I || I <- [0, 1, 2],
            author(Key, #{ index => I, root_certificate_info => Info })],
        ?assertEqual(1, length(Authors))
    end, lists:seq(1, 50)).

%% The bound on a root-endorse request is twice the largest real one: an
%% ANS-104 intent whose operation fills what bridge-root accepts (2,048
%% bytes). Below the bound with no RSA-PSS signature, or above it signed,
%% the request is refused before it can queue on the loop.
root_endorse_bound_test() ->
    hb:init(),
    Opts = #{ <<"store">> => hb_test_utils:test_store() },
    Wallet = ar_wallet:new(),
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    Root = Id(),
    Base = #{ <<"certificate-version">> => <<"pusd-root/v1">>, <<"target">> => Root,
        <<"author">> => hb_util:human_id(ar_wallet:to_address(Wallet)),
        <<"attestor-epoch">> => <<"7">>, <<"action">> => <<"Ledger-Release">>,
        <<"ledger">> => Id(), <<"root-sequence">> => <<"1">> },
    Operation = maps:without([<<"target">>, <<"author">>, <<"certificate-version">>], Base),
    Fill = 2048 - byte_size(hb_json:encode(Operation#{ <<"moves">> => <<>> })),
    Largest = Base#{ <<"moves">> => binary:copy(<<"9">>, Fill) },
    2048 = byte_size(hb_json:encode(maps:without(
        [<<"target">>, <<"author">>, <<"certificate-version">>], Largest))),
    Signed = hb_message:commit(Largest, #{ <<"priv-wallet">> => Wallet }, <<"ans104@1.0">>),
    % As it arrives over HTTP: the ANS-104 item decoded by its codec.
    Item = hb_message:convert(Signed, <<"ans104@1.0">>, Opts),
    Received = hb_message:convert(Item, <<"structured@1.0">>, <<"ans104@1.0">>, Opts),
    ?assert(erlang:external_size(Signed) < 8192),
    ?assert(erlang:external_size(Received) < 8192),
    ?assert(endorsable(Signed, Opts)),
    ?assert(endorsable(Received, Opts)),
    Padded = hb_message:commit(Largest#{ <<"pad">> => binary:copy(<<"p">>, ?ENDORSE_MAX_BYTES) },
        #{ <<"priv-wallet">> => Wallet }, <<"ans104@1.0">>),
    ?assertNot(endorsable(Padded, Opts)),
    ?assertNot(endorsable(Largest, Opts)),
    ?assertNot(endorsable(Largest#{ <<"commitments">> => #{ <<"x">> =>
        #{ <<"type">> => <<"hmac-sha256">>, <<"commitment-device">> => <<"httpsig@1.0">> } } }, Opts)),
    ?assertNot(endorsable(Largest#{ <<"commitments">> => not_a_map }, Opts)),
    % Refused at the endpoint with no loop running: it never reached one.
    stop_loop(),
    Refused = {error, <<"A signed root operation is required">>},
    ?assertEqual(Refused, root_endorse(#{}, #{ <<"certificate">> => Padded }, Opts)),
    ?assertEqual(Refused, root_endorse(#{}, #{ <<"certificate">> => Largest }, Opts)),
    ?assertEqual({error, <<"The bridge loop is not running on this node">>},
        root_endorse(#{}, #{ <<"certificate">> => Signed }, Opts)).

served_rows_test_() ->
    {timeout, 60, fun served_rows/0}.

%% `keys' and `status' are answered with the loop suspended: they never
%% queue on it, and neither does an endorse request, which the endorser
%% answers. The keys' possession proof is made once, at start. A queued
%% endorse request whose caller has stopped waiting gets no answer.
served_rows() ->
    hb:init(),
    stop_loop(),
    Dir = <<"/tmp/bridge-served-", (hb_util:human_id(crypto:strong_rand_bytes(32)))/binary>>,
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => hb_test_utils:test_store() },
    Cfg = (ao_test_cfg(<<"no-such-pusd">>, Dir))#{ <<"scheduler-url">> => <<"http://127.0.0.1:1">>,
        <<"interval">> => 600000 },
    St = initial_state(Cfg, Opts),
    ?assertEqual(public_keys(St), maps:get(public, St)),
    Loop = spawn(fun() -> init(Cfg, Opts) end),
    try
        hb_util:wait_until(fun() ->
            case served(status) of
                {ok, #{ <<"body">> := B }} -> maps:get(<<"last-pass">>, hb_json:decode(B)) =/= 0
                    orelse maps:get(<<"last-error">>, hb_json:decode(B)) =/= null;
                _ -> false
            end
        end, 10000),
        erlang:suspend_process(Loop),
        {ok, #{ <<"body">> := KeysJSON }} = keys(#{}, #{}, #{}),
        ?assertEqual(hb_json:decode(hb_json:encode(maps:get(public, St))), hb_json:decode(KeysJSON)),
        ?assertMatch({ok, #{ <<"body">> := _ }}, status(#{}, #{}, #{})),
        Endorser = endorser(),
        Late = make_ref(),
        Endorser ! {{root_endorse, #{}}, self(), Late, erlang:monotonic_time(millisecond) - 1},
        Live = make_ref(),
        Endorser ! {{root_endorse, #{}}, self(), Live, erlang:monotonic_time(millisecond) + 5000},
        receive {Live, Reply} -> ?assertMatch({error, _}, Reply)
        after 5000 -> error(no_answer_in_time)
        end,
        erlang:resume_process(Loop),
        receive {Late, _} -> error(answered_after_deadline)
        after 200 -> ok
        end
    after
        stop_and_wait(Loop)
    end,
    ?assertMatch({error, _}, status(#{}, #{}, #{})).

%% Endorsement is judged against the root as the request finds it, by the
%% pass's own planners, with nothing planned by any pass: an Attestor-Apply
%% this member's operator approved, a mint of a deposit its chain scan found.
%% A view without the approval, a minted deposit, or a view behind the
%% root's head endorses none of them.
request_driven_endorsement_test() ->
    [MeWallet, PeerWallet] = [ar_wallet:new() || _ <- lists:seq(1, 2)],
    Address = fun(W) -> hb_util:human_id(ar_wallet:to_address(W)) end,
    Me = Address(MeWallet), Peer = Address(PeerWallet),
    Root = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Holder = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{<<"priv-wallet">> => MeWallet, <<"store">> => hb_test_utils:test_store()},
    Hex = fun(B) -> <<"0x", (binary:encode_hex(B, lowercase))/binary>> end,
    MyBls = blst_nif:keygen(<<42:256>>),
    Members = [#{<<"ao">> => Me, <<"bls">> => Hex(element(2, MyBls))},
        #{<<"ao">> => Peer, <<"bls">> => Hex(element(2, blst_nif:keygen(<<9:256>>)))}],
    Token = <<"0x2222222222222222222222222222222222222222">>,
    Proposal = #{<<"id">> => 3, <<"status">> => <<"open">>, <<"op">> => <<"migrate">>},
    InfoOf = fun(Approvals, Floor) -> #{<<"epoch">> => 2, <<"attestors">> => Members,
        <<"ledgers">> => #{}, <<"proposals">> => [Proposal#{<<"approvals">> => Approvals}],
        <<"processed">> => #{<<"base">> => #{<<"floor">> => Floor, <<"above">> => []}}} end,
    ViewOf = fun(Info) -> {#{<<"bridgeinfo">> => hb_json:encode(Info),
        <<"rootintents">> => <<"{}">>, <<"withdrawals">> => <<"[]">>}, Opts} end,
    St = #{cfg => #{<<"pusd">> => Root}, opts => Opts, me => Me,
        keys => #{bls => MyBls}, releases => #{}, lane_committee => [],
        deposits => #{<<"base:4">> => #{kind => deposit, chain => <<"base">>, nonce => 4,
            token => Token, recipient => Holder, amount => <<"9">>}}},
    Base = #{<<"certificate-version">> => <<"pusd-root/v1">>, <<"target">> => Root,
        <<"author">> => Peer, <<"attestor-epoch">> => <<"2">>},
    Sign = fun(P) -> hb_message:commit(P, #{<<"priv-wallet">> => PeerWallet}, <<"ans104@1.0">>) end,
    Apply = Sign(Base#{<<"action">> => <<"Attestor-Apply">>, <<"proposal-id">> => <<"3">>}),
    Mint = Sign(Base#{<<"action">> => <<"Bridge-Mint">>, <<"chain">> => <<"base">>,
        <<"deposit-id">> => <<"base:4">>, <<"token">> => Token, <<"recipient">> => Holder,
        <<"quantity">> => <<"9">>}),
    Head = #{slot => 9, head => 9, stopped => null},
    Approved = ViewOf(InfoOf(#{Me => true}, 3)),
    ?assertMatch({ok, #{<<"signer">> := Me}}, endorse(Apply, Approved, Head, St)),
    ?assertMatch({ok, #{<<"signer">> := Me}}, endorse(Mint, Approved, Head, St)),
    % The operator has not approved: the same request is refused.
    ?assertMatch({error, _}, endorse(Apply, ViewOf(InfoOf(#{Peer => true}, 3)), Head, St)),
    % The root has minted the deposit: no mint plan, no endorsement.
    ?assertMatch({error, _}, endorse(Mint, ViewOf(InfoOf(#{Me => true}, 4)), Head, St)),
    Behind = #{slot => 7, head => 9, stopped => <<"catching up to the schedule: slot 7 of 9">>},
    ?assertEqual({error, <<"Verified root state is still catching up">>},
        endorse(Apply, Approved, Behind, St)).

%% A chain signature for a record the replica holds is made on request, once:
%% the second request is the same answer from memory. A record it does not
%% hold, or a withdrawal when this node is not a member, is not found.
chain_sig_on_request_test() ->
    Me = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Root = hb_util:human_id(crypto:strong_rand_bytes(32)),
    W = #{<<"id">> => <<"11">>, <<"chain">> => <<"base">>, <<"status">> => <<"pending">>,
        <<"amount">> => <<"1">>, <<"to">> => <<"0x3333333333333333333333333333333333333333">>,
        <<"token">> => <<"0x2222222222222222222222222222222222222222">>},
    Info = fun(Set) -> #{<<"epoch">> => 2, <<"namespace">> => 0, <<"attestors">> => Set} end,
    View = fun(I) -> {#{<<"bridgeinfo">> => hb_json:encode(I),
        <<"withdrawals">> => hb_json:encode([W])}, #{}} end,
    E = #{me => Me, keys => #{base => binary:copy(<<1>>, 32)}, opts => #{}, sigs => #{},
        ctx => #{cfg => #{<<"pusd">> => Root, <<"base">> => #{<<"chain-id">> => 8453,
            <<"contract">> => <<"0x1111111111111111111111111111111111111111">>}}}},
    Member = View(Info([#{<<"ao">> => Me}])),
    {{ok, #{<<"sig">> := <<"0x", _/binary>>} = Answer}, E1} =
        chain_sig_now(withdrawal, <<"11">>, Member, E),
    ?assertEqual(1, map_size(maps:get(sigs, E1))),
    ?assertMatch({{ok, Answer}, E1}, chain_sig_now(withdrawal, <<"11">>, Member, E1)),
    % The same signature the pass makes for it.
    Pass = chain_signatures(Info([#{<<"ao">> => Me}]), [W], 2,
        maps:merge(maps:get(ctx, E), maps:with([me, keys], E))),
    ?assertEqual({ok, Answer}, chain_sig_answer(withdrawal, <<"11">>, Pass)),
    ?assertMatch({{error, not_found}, _}, chain_sig_now(withdrawal, <<"12">>, Member, E)),
    ?assertMatch({{error, not_found}, _}, chain_sig_now(proposal, <<"11">>, Member, E)),
    ?assertMatch({{error, not_found}, _},
        chain_sig_now(withdrawal, <<"11">>, View(Info([#{<<"ao">> => Root}])), E)).

%% A ledger the root still lists whose process is gone: its node answers
%% every request after a slow miss (here 100 ms). The 216 move receipts that
%% name it cost one read of its process and one skipped item, not 216 sends
%% skipped one by one.
dead_ledger_is_one_read_test_() ->
    {timeout, 120, fun dead_ledger_is_one_read/0}.

dead_ledger_is_one_read() ->
    hb:init(),
    Calls = counters:new(1, []),
    {ok, URL, Handle} = hb_mock_server:start([{"/[...]", dead,
        fun(_) -> counters:add(Calls, 1, 1), timer:sleep(100), {404, <<>>} end}]),
    Id = fun() -> hb_util:human_id(crypto:strong_rand_bytes(32)) end,
    Root = Id(), Dead = Id(), Account = Id(),
    Opts = #{ <<"priv-wallet">> => ar_wallet:new(), <<"store">> => hb_test_utils:test_store(),
        <<"hosts-block-internal">> => false },
    Info = #{ <<"epoch">> => 2, <<"attestors">> => [],
        <<"ledgers">> => #{ Dead => #{ <<"status">> => <<"active">>, <<"scheduler">> => Id() } } },
    Receipts = [#{ <<"key">> => <<Dead/binary, "|", (integer_to_binary(N))/binary>>,
        <<"root">> => Root, <<"source">> => Dead, <<"destination">> => Root,
        <<"moveId">> => integer_to_binary(N), <<"account">> => Account,
        <<"quantity">> => <<"1">>, <<"status">> => <<"rejected">>, <<"error">> => <<"x">>,
        <<"epoch">> => 2 } || N <- lists:seq(1, 216)],
    St = #{ cfg => #{ <<"pusd">> => Root, <<"scheduler-url">> => URL,
            <<"fast-ledgers">> => #{ Dead => #{ <<"node">> => URL } } },
        opts => Opts, me => Id(), sent => #{}, skipped => #{}, root_intents => #{} },
    try
        T0 = erlang:monotonic_time(millisecond),
        St1 = relay_fast_ledgers(Info, [], [], Receipts, 2, St),
        Ms = erlang:monotonic_time(millisecond) - T0,
        ?debugFmt("216 receipts naming a dead ledger: ~p ms, ~p requests to its node",
            [Ms, counters:get(Calls, 1)]),
        ?assertEqual([<<"ledger:", Dead/binary>>], maps:keys(maps:get(skipped, St1))),
        ?assert(counters:get(Calls, 1) =< 2),
        ?assert(Ms < 5000),
        % The next pass, within the retry, does not read it again: still one
        % skipped item, no request.
        Before = counters:get(Calls, 1),
        St2 = relay_fast_ledgers(Info, [], [], Receipts, 2, St1#{ skipped := #{} }),
        ?assertEqual([<<"ledger:", Dead/binary>>], maps:keys(maps:get(skipped, St2))),
        ?assertEqual(Before, counters:get(Calls, 1)),
        #{ Dead := {_, First} } = maps:get(unread_ledgers, St2),
        ?assertEqual(?LEDGER_FIRST_RETRY_MS, First),
        % Past it, it is read once more, and a second failure waits twice as
        % long, never more than the retry.
        Past = fun(S) -> maps:map(fun(_, {_, D}) -> {erlang:monotonic_time(millisecond) - 1, D} end,
            maps:get(unread_ledgers, S)) end,
        St3 = relay_fast_ledgers(Info, [], [], Receipts, 2, St2#{ skipped := #{}, unread_ledgers := Past(St2) }),
        ?assert(counters:get(Calls, 1) > Before),
        ?assertMatch(#{ Dead := {_, 10000} }, maps:get(unread_ledgers, St3)),
        Capped = maps:map(fun(_, {_, _}) -> {erlang:monotonic_time(millisecond) - 1, ?LEDGER_RETRY_MS} end,
            maps:get(unread_ledgers, St3)),
        St4 = relay_fast_ledgers(Info, [], [], Receipts, 2, St3#{ skipped := #{}, unread_ledgers := Capped }),
        ?assertMatch(#{ Dead := {_, ?LEDGER_RETRY_MS} }, maps:get(unread_ledgers, St4))
    after hb_mock_server:stop(Handle)
    end.
