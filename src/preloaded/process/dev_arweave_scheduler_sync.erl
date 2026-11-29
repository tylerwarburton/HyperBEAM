%%% @doc Global Arweave synchronization for `~arweave-scheduler@1.0'. A
%%% single serialized pass walks each confirmed block once and builds the
%%% inverted `targets/<address>/<ordinate> -> TXID' index used by every
%%% process schedule.
%%%
%%% A block is indexed only when its fields recompute its `indep_hash' (which
%%% commits its height, its previous block and its transaction list in order),
%%% it extends the last indexed block -- the first one, at
%%% `arweave-scheduler-from', must BE the pinned
%%% `arweave-scheduler-from-hash' -- `arweave-scheduler-confirmation-depth'
%%% blocks that pass the same checks extend it in turn, and the signed headers
%%% of its transactions recompute its `tx_root'. Anything else stops the sync.
%%%
%%% What this does not check is proof of work: a gateway can still mint blocks
%%% that extend the pinned anchor. The gateway is trusted for that, and only
%%% for that; independent sources per node are the documented next step.
%%%
%%% Cost: one block and one header per transaction in it, each fetched once.
%%% Membership needs nothing more -- the `indep_hash' commits the TXID list
%%% and a header's signature reproduces its TXID -- but the index needs every
%%% header anyway: which process a transaction targets is only in its header,
%%% so a schedule that read only "its" transactions would have to trust
%%% whoever listed them, and a lagging list would silently drop messages. A
%%% header is verified as the raw record Arweave signed; only one that names a
%%% target is converted to a HyperBEAM message, and one with no message form
%%% is a message to nobody, so a stranger's odd transaction cannot stop the
%%% index. The
%%% blocks that confirm a batch open the next one, so are not fetched twice;
%%% a gateway's `retry-after' is waited out; every listed gateway shares the
%%% reads (the soonest free one is asked first); and one call advances the index
%%% for at most `arweave-scheduler-sync-budget-ms', so a read returns the
%%% committed (older, still complete) schedule instead of waiting out a
%%% catch-up.
-module(dev_arweave_scheduler_sync).
-export([sync/1, process/2, follow/1, from_height/1, confirmed_tip/1]).
-export([fetch_block/2, fetch_header/2, spawn_ordinate/2]).
-export([targets/1, ordinate/2, parse_ordinate/1]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(ARWEAVE_DEVICE, <<"~arweave@2.9">>).
-define(DEFAULT_CONFIRMATION_DEPTH, 2).
-define(DEFAULT_FROM_HEIGHT, 1968888).
-define(DEFAULT_BLOCK_BATCH, 8).
-define(DEFAULT_BLOCK_WORKERS, 4).
-define(DEFAULT_HEADER_WORKERS, 32).
-define(DEFAULT_FETCH_ATTEMPTS, 20).
-define(DEFAULT_FETCH_RETRY_MS, 250).
-define(DEFAULT_SYNC_INTERVAL_MS, 1000).
-define(DEFAULT_SYNC_BUDGET_MS, 20000).
-define(MAX_RETRY_WAIT_MS, 120000).
-define(MAX_BACKOFF_MS, 30000).
-define(PROCESS_IDLE_MS, 1000).

%% @doc Bring the global target index to the confirmed chain frontier. The
%% pass is serialized per scheduler store, and repeated callers within
%% the short check interval reuse the completed global record without another
%% network-tip request.
sync(Opts) ->
    Store = scheduler_store(Opts),
    exclusive(
        {?MODULE, sync, Store},
        fun(Cached) -> sync_request(Cached, Opts) end
    ).

%% @doc Synchronize the global index and materialize one process's relevant
%% entries into contiguous AO slots. Each process is serialized independently;
%% the completed global record bounds entries visible during materialization.
process(ProcessID, Opts) ->
    case canonical_process_id(ProcessID) of
        {ok, HumanProcessID} ->
            Store = scheduler_store(Opts),
            maybe
                {ok, Global} ?= sync(Opts),
                exclusive(
                    {?MODULE, process, Store, HumanProcessID},
                    fun(_State) ->
                        {
                            materialize_process(HumanProcessID, Global, Opts),
                            undefined
                        }
                    end,
                    ?PROCESS_IDLE_MS
                )
            end;
        error ->
            {error,
                #{
                    <<"status">> => 422,
                    <<"reason">> =>
                        <<"Arweave process ID must be a canonical TXID.">>
                }
            }
    end.

%% The runner keeps, besides the last committed record, the verified blocks
%% past it that confirmed the last batch (`Ahead'): the next batch indexes
%% them, so they are not fetched again. Any failure drops them.
sync_request(Cached, Opts) ->
    case recent_state(Cached, Opts) of
        {ok, _} = Recent -> {Recent, Cached};
        stale ->
            Result =
                do_sync(
                    dev_arweave_scheduler_cache:read_global(Opts),
                    cached_ahead(Cached),
                    Opts
                ),
            case Result of
                {ok, State, Ahead} ->
                    {
                        {ok, State},
                        {erlang:monotonic_time(millisecond), State, Ahead}
                    };
                _ -> {Result, undefined}
            end
    end.

cached_ahead({_CheckedAt, _State, Ahead}) -> Ahead;
cached_ahead(_) -> [].

recent_state(Cached, Opts) ->
    Interval =
        hb_util:int(
            hb_opts:get(
                arweave_scheduler_sync_interval,
                ?DEFAULT_SYNC_INTERVAL_MS,
                Opts
            )
        ),
    Now = erlang:monotonic_time(millisecond),
    ConfiguredFrom = from_height(Opts),
    case Cached of
        {CheckedAt, State, _Ahead}
                when Interval > 0, Now - CheckedAt < Interval ->
            case hb_util:int(hb_maps:get(<<"from">>, State, -1, #{})) of
                ConfiguredFrom -> {ok, State};
                _ -> stale
            end;
        _ -> stale
    end.

%% @doc Advance the index toward the confirmed tip for at most
%% `arweave-scheduler-sync-budget-ms' (at least one batch), and return the
%% record committed so far. A caller -- a `/now' read among them -- gets a
%% complete, if older, schedule instead of waiting out an hours-long catch-up;
%% the next call continues from there.
do_sync(StateResult, Opts) ->
    case do_sync(StateResult, [], Opts) of
        {ok, State, _Ahead} -> {ok, State};
        Error -> Error
    end.
do_sync(StateResult, Ahead, Opts) ->
    From = from_height(Opts),
    Deadline = erlang:monotonic_time(millisecond) + sync_budget(Opts),
    maybe
        {ok, Upper} ?= confirmed_tip(Opts),
        {ok, State} ?= initial_state(StateResult, From, from_hash(Opts)),
        sync_blocks(State, Upper, Ahead, Deadline, Opts)
    end.

sync_budget(Opts) ->
    hb_util:int(
        hb_opts:get(
            arweave_scheduler_sync_budget_ms,
            ?DEFAULT_SYNC_BUDGET_MS,
            Opts
        )
    ).

initial_state(_, _From, not_found) ->
    {error, #{ <<"status">> => 500,
        <<"reason">> => <<"No arweave-scheduler-from-hash is pinned.">> }};
initial_state(not_found, From, FromHash) ->
    {ok, #{ <<"from">> => From, <<"to">> => From - 1, <<"from-hash">> => FromHash }};
initial_state({ok, State}, From, FromHash) ->
    case {hb_util:int(hb_maps:get(<<"from">>, State, -1, #{})),
            hb_maps:get(<<"from-hash">>, State, not_found, #{})} of
        {From, FromHash} -> {ok, State};
        {StoredFrom, _} ->
            {error,
                #{
                    <<"status">> => 409,
                    <<"reason">> =>
                        <<"Configured scheduler rollout height does not match ",
                            "the existing global synchronization record.">>,
                    <<"configured-from">> => From,
                    <<"stored-from">> => StoredFrom
                }
            }
    end;
initial_state({error, not_found}, From, FromHash) ->
    initial_state(not_found, From, FromHash);
initial_state(Error, _From, _FromHash) -> Error.

sync_blocks(State = #{ <<"to">> := To }, Upper, Ahead, _Deadline, _Opts)
        when To >= Upper ->
    {ok, State, Ahead};
sync_blocks(State = #{ <<"to">> := To }, Upper, Ahead, Deadline, Opts) ->
    BatchEnd =
        min(
            Upper,
            To +
                max(
                    1,
                    hb_util:int(
                        hb_opts:get(
                            arweave_scheduler_block_batch,
                            ?DEFAULT_BLOCK_BATCH,
                            Opts
                        )
                    )
                )
        ),
    % The batch and the descendants that confirm it, verified as one chain;
    % only the batch is indexed. The descendants are kept: they open the next
    % batch's chain, which verifies them again from the new record (and fails,
    % dropping them, if they no longer link to what is served after them).
    Heights = lists:seq(To + 1, BatchEnd + confirmation_depth(Opts)),
    maybe
        {ok, Chain} ?= fetch_blocks(Heights, Ahead, Opts),
        {ok, _} ?= validate_blocks(Chain, State, Opts),
        {Blocks, Descendants} = lists:split(BatchEnd - To, Chain),
        {ok, NewState} ?= validate_blocks(Blocks, State, Opts),
        ok ?= index_blocks(Blocks, Opts),
        ok ?= write_blocks(Blocks, Opts),
        {ok, _} ?=
            dev_arweave_scheduler_cache:write_global(NewState, Opts),
        case erlang:monotonic_time(millisecond) >= Deadline of
            true -> {ok, NewState, Descendants};
            false -> sync_blocks(NewState, Upper, Descendants, Deadline, Opts)
        end
    end.

%% @doc Fetch one bounded batch of canonical blocks concurrently, taking the
%% heights already verified in `Ahead' from it.
fetch_blocks(Heights, Ahead, Opts) ->
    Results =
        hb_pmap:parallel_map(
            Heights,
            fun(Height) ->
                case lists:keyfind(Height, 1, Ahead) of
                    {Height, Block} -> {ok, Block};
                    false -> fetch_block(Height, Opts)
                end
            end,
            max(
                1,
                hb_util:int(
                    hb_opts:get(
                        arweave_scheduler_block_workers,
                        ?DEFAULT_BLOCK_WORKERS,
                        Opts
                    )
                )
            )
        ),
    collect_blocks(Heights, Results, []).

%% @doc Pair fetched blocks with their requested heights or surface an error.
collect_blocks([], [], Blocks) ->
    {ok, lists:reverse(Blocks)};
collect_blocks([Height | Heights], [{ok, Block} | Results], Blocks) ->
    collect_blocks(Heights, Results, [{Height, Block} | Blocks]);
collect_blocks(_Heights, [Error | _], _Blocks) ->
    Error.

%% @doc Validate an entire batch's height and previous-hash chain in order.
validate_blocks([], State, _Opts) ->
    {ok, State};
validate_blocks([{Height, Block} | Blocks], State, Opts) ->
    maybe
        ok ?= validate_block(Height, State, Block, Opts),
        BlockHash = hb_maps:get(<<"indep-hash">>, Block, not_found, Opts),
        true ?= is_binary(BlockHash),
        validate_blocks(
            Blocks,
            State#{
                <<"to">> => Height,
                <<"block-hash">> => BlockHash
            },
            Opts
        )
    else
        false ->
            {error,
                #{
                    <<"status">> => 502,
                    <<"reason">> => <<"Arweave block has no canonical hash.">>,
                    <<"block-height">> => Height
                }
            };
        Error -> Error
    end.

%% @doc Cache each validated block after its transaction headers are indexed.
write_blocks([], _Opts) ->
    ok;
write_blocks([{Height, Block} | Blocks], Opts) ->
    case dev_arweave_scheduler_cache:write_block(Height, Block, Opts) of
        {ok, _} -> write_blocks(Blocks, Opts);
        Error -> Error
    end.

%% @doc Index a batch through one global header-worker limit before one
%% frontier commit makes the complete batch visible to materialization.
index_blocks(Blocks, Opts) ->
    Transactions =
        lists:append(
            [
                block_transactions(Height, Block, Opts)
            ||
                {Height, Block} <- Blocks
            ]
        ),
    Indexed =
        hb_pmap:parallel_map(
            Transactions,
            fun({Height, Index, TXID}) ->
                index_transaction(Height, Index, TXID, Opts)
            end,
            max(
                1,
                hb_util:int(
                    hb_opts:get(
                        arweave_scheduler_header_workers,
                        ?DEFAULT_HEADER_WORKERS,
                        Opts
                    )
                )
            )
        ),
    maybe
        {ok, Entries} ?= collect_indexed(Indexed, []),
        ok ?= verify_tx_roots(Blocks, Entries, Opts),
        dev_arweave_scheduler_cache:write_targets(
            lists:append([Targets || {_Height, _TX, Targets} <- Entries]),
            Opts
        )
    end.

%% @doc Each block's transactions, as their signed headers say, recompute the
%% block's `tx_root'.
verify_tx_roots(Blocks, Entries, Opts) ->
    Mismatched =
        [
            Height
        ||
            {Height, Block} <- Blocks,
            ar_block:tx_root(
                [TX || {TXHeight, TX, _} <- Entries, TXHeight =:= Height],
                Height
            ) =/= hb_util:decode(hb_maps:get(<<"tx-root">>, Block, <<>>, Opts))
        ],
    case Mismatched of
        [] -> ok;
        [Height | _] ->
            {error,
                #{
                    <<"status">> => 502,
                    <<"reason">> =>
                        <<"Arweave block transactions do not recompute its ",
                            "tx_root.">>,
                    <<"block-height">> => Height
                }
            }
    end.

%% @doc Enumerate one block's transactions with their lossless ordinates.
block_transactions(Height, Block, Opts) ->
    TXIDs =
        [
            hb_util:human_id(TXID)
        ||
            TXID <- hb_maps:get(<<"txs">>, Block, [], Opts)
        ],
    [
        {Height, Index, TXID}
    ||
        {Index, TXID} <-
            lists:zip(lists:seq(0, length(TXIDs) - 1), TXIDs)
    ].

materialize_process(ProcessID, Global, Opts) ->
    maybe
        {ok, State} ?= ensure_process(ProcessID, Global, Opts),
        materialize_targets(ProcessID, State, Global, Opts)
    end.

ensure_process(ProcessID, Global, Opts) ->
    case dev_arweave_scheduler_cache:read_process(ProcessID, Opts) of
        {ok, State} -> {ok, State};
        not_found -> initialize_process(ProcessID, Global, Opts);
        {error, not_found} -> initialize_process(ProcessID, Global, Opts);
        Error -> Error
    end.

initialize_process(
        ProcessID,
        Global = #{ <<"from">> := From, <<"to">> := To },
        Opts
    ) ->
    maybe
        {ok, Height, Index, SpawnOrdinate} ?= spawn_ordinate(ProcessID, Opts),
        ok ?= require_covered_spawn(ProcessID, Height, From, To),
        {ok, TX} ?= fetch_header(ProcessID, Opts),
        {ok, Header} ?= process_message(ProcessID, TX, Opts),
        {ok, _} ?=
            dev_arweave_scheduler_cache:write_header(Header, Opts),
        {ok, _} ?=
            dev_arweave_scheduler_cache:write_execution_header(Header, Opts),
        ok ?=
            write_assignment(
                ProcessID,
                0,
                Height,
                Index,
                ProcessID,
                Opts
            ),
        State =
            #{
                <<"process">> => ProcessID,
                <<"spawn-ordinate">> => SpawnOrdinate,
                <<"synced-to">> => Height - 1,
                <<"next-slot">> => 1
            },
        {ok, _} ?=
            dev_arweave_scheduler_cache:write_process(ProcessID, State, Opts),
        {ok, State}
    else
        Error -> Error
    end.

%% @doc A process is scheduled only if its spawn has a message form. Unlike a
%% stranger's transaction it is refused, not passed over: that stops this one
%% process, never the index.
process_message(ProcessID, TX, Opts) ->
    case message(ProcessID, TX, Opts) of
        {ok, Header} -> {ok, Header};
        not_message ->
            {error,
                #{
                    <<"status">> => 422,
                    <<"reason">> =>
                        <<"Process transaction has no HyperBEAM message form.">>,
                    <<"process">> => ProcessID
                }
            }
    end.

require_covered_spawn(_ProcessID, Height, From, _To) when Height < From ->
    {error,
        #{
            <<"status">> => 409,
            <<"reason">> =>
                <<"Process predates the Arweave scheduler rollout height.">>,
            <<"spawn-height">> => Height,
            <<"indexed-from">> => From
        }
    };
require_covered_spawn(ProcessID, Height, _From, To) when Height > To ->
    {error,
        #{
            <<"status">> => 425,
            <<"reason">> =>
                <<"Process spawn block is not yet in the confirmed index.">>,
            <<"process">> => ProcessID,
            <<"spawn-height">> => Height,
            <<"indexed-to">> => To
        }
    };
require_covered_spawn(_ProcessID, _Height, _From, _To) -> ok.

materialize_targets(
        _ProcessID,
        State = #{ <<"synced-to">> := SyncedTo },
        #{ <<"to">> := GlobalTo },
        _Opts
    ) when SyncedTo >= GlobalTo ->
    {ok, State};
materialize_targets(ProcessID, State, Global, Opts) ->
    maybe
        ok ?=
            dev_arweave_scheduler_cache:ensure_target_root(ProcessID, Opts),
        {ok, Ordinates} ?=
            dev_arweave_scheduler_cache:list_targets(ProcessID, Opts),
        TargetOrdinates =
            lists:filtermap(
                fun(Ordinate) ->
                    case parse_ordinate(Ordinate) of
                        {ok, Position} -> {true, {Position, Ordinate}};
                        error -> false
                    end
                end,
                Ordinates
            ),
        Selected = select_targets(lists:sort(TargetOrdinates), State, Global),
        write_process_assignments(ProcessID, Selected, State, Global, Opts)
    end.

select_targets(
        Targets,
        #{
            <<"spawn-ordinate">> := SpawnOrdinate,
            <<"synced-to">> := SyncedTo
        },
        #{ <<"to">> := GlobalTo }
    ) ->
    {ok, SpawnPosition} = parse_ordinate(SpawnOrdinate),
    [
        {Position, Ordinate}
    ||
        {Position = {Height, _Index}, Ordinate} <- Targets,
        Position > SpawnPosition,
        Height > SyncedTo,
        Height =< GlobalTo
    ].

write_process_assignments(
        ProcessID,
        Targets,
        State = #{ <<"next-slot">> := NextSlot },
        Global,
        Opts
    ) ->
    case write_process_assignments(ProcessID, Targets, NextSlot, Opts) of
        {ok, NewNextSlot} ->
            compute_on_schedule(ProcessID, NextSlot, NewNextSlot, Opts),
            NewState =
                State#{
                    <<"synced-to">> =>
                        hb_maps:get(<<"to">>, Global, not_found, Opts),
                    <<"next-slot">> => NewNextSlot
                },
            case dev_arweave_scheduler_cache:write_process(
                ProcessID,
                NewState,
                Opts
            ) of
                {ok, _} -> {ok, NewState};
                Error -> Error
            end;
        Error -> Error
    end.

%% @doc A slot this node learns is computed promptly, as `scheduler@1.0'
%% computes the slots it assigns (`dev_scheduler_server:compute_on_schedule').
%% An Arweave schedule is pulled, not pushed: a sync writes new slots when
%% somebody asks, and nothing then computed them, so `/now' stayed at the old
%% slot. The PUSD bridge waited on exactly that: every attestor had signed a
%% deposit, PUSD held the three messages at slots 17-19, and the credit never
%% appeared until a compute was forced by hand (2026-11-04).
%%
%% It is the node's compute, under the same rule as `scheduler@1.0''s: the
%% new head goes to the process's one follower (`follower/2'), which computes
%% through the process's worker, one compute in flight, heads that arrive
%% meanwhile collapsing into the newest -- and only from options that compute
%% with workers. Options without them (a bridge replica, a follower's
%% isolated copy: `lib_bridge_replica:execution_opts/3') compute what their
%% caller asks and nothing else. This used to spawn a compute per
%% materialization, under whatever options the materializing call carried:
%% a replica catching up materialized, so each new block started another
%% replay of PUSD in the replica's stores, without a worker and storing
%% nothing, which itself materialized and started more. On the Paralith node
%% 10-14 of them ran at once, 3,140 computes of 594 slots in 427 s, ~9.5 of
%% 13.75 busy cores (2026-11-23). `process-compute-on-schedule' false turns
%% it off.
compute_on_schedule(_ProcessID, From, To, _Opts) when To =< From -> ok;
compute_on_schedule(ProcessID, _From, To, Opts) ->
    Enabled =
        hb_util:atom(hb_opts:get(<<"process-compute-on-schedule">>, true, Opts))
            =/= false,
    case Enabled andalso workers(Opts) of
        false -> ok;
        true ->
            follower(ProcessID, Opts) ! {head, To - 1},
            ok
    end.

%% The test `dev_scheduler_server' makes: whether these options compute
%% through a process worker.
workers(Opts) ->
    hb_opts:get(<<"process-workers">>, false, Opts) == true orelse
        hb_opts:get(<<"process-worker-spawn">>, false, Opts) == true.

%% @doc One pass of the node's background follow (`hb_http_server'): bring
%% the global index to the confirmed tip, then materialize each process named
%% in `arweave-scheduler-follow-processes' and have it computed to its head.
%% A process scheduled by Arweave is pulled, not pushed: without this, its
%% new slots are written only when somebody reads its schedule, and with
%% `process-now-from-cache' its `/now' stays at the last slot anybody
%% computed -- the PUSD root was kept current by a laptop calling
%% `compute&slot=<slot/current>' on every node every 20 s (2026-11).
%%
%% Only the listed processes are followed. Following computes a process
%% forever, on every new block, with this node's resources; a list the
%% operator writes is bounded and cannot be grown by a stranger asking a
%% public node for some process once. A process that is not Arweave-
%% scheduled, or not spawned yet, fails its materialization and is retried
%% the next pass; it holds back no other.
follow(Opts) ->
    case sync(Opts) of
        {ok, _} = Synced ->
            lists:foreach(
                fun(ProcessID) -> follow_process(ProcessID, Opts) end,
                followed(Opts)
            ),
            Synced;
        Error -> Error
    end.

followed(Opts) ->
    case hb_opts:get(<<"arweave-scheduler-follow-processes">>, [], Opts) of
        IDs when is_list(IDs) -> lists:usort([ hb_util:bin(ID) || ID <- IDs ]);
        ID when is_binary(ID) ->
            lists:usort(binary:split(ID, <<",">>, [global, trim_all]));
        _ -> []
    end.

%% Materializing the new slots hands their head to the process's follower
%% (`compute_on_schedule/4'), and each pass sends the head again: the
%% follower computes it when it is past the last head it computed, so a
%% compute that failed, or a node that restarted between materializing and
%% computing, is caught up by the next pass instead of waiting for the next
%% slot.
follow_process(ProcessID, Opts) ->
    try process(ProcessID, Opts) of
        {ok, #{ <<"next-slot">> := NextSlot }} when NextSlot > 0 ->
            follower(ProcessID, Opts) ! {head, NextSlot - 1};
        {ok, _} -> ok;
        Error ->
            ?event(warning, {arweave_follow_failed, {process, ProcessID},
                {error, Error}})
    catch Class:Reason ->
        ?event(warning, {arweave_follow_failed, {process, ProcessID},
            {class, Class}, {reason, Reason}})
    end.

%% One follower per followed process, for the life of the node: at most one
%% compute of the process in flight from following, however slow it is.
%% Heads that arrive meanwhile collapse into the newest.
follower(ProcessID, Opts) ->
    hb_name:singleton(
        {?MODULE, follower, ProcessID},
        fun() -> follower_loop(ProcessID, -1, Opts) end
    ).

follower_loop(ProcessID, Computed, Opts) ->
    receive
        {head, Head0} ->
            Head = newest_head(Head0),
            case Head > Computed of
                false -> follower_loop(ProcessID, Computed, Opts);
                true ->
                    follower_loop(ProcessID,
                        follow_compute(ProcessID, Head, Computed, Opts), Opts)
            end
    end.

newest_head(Head) ->
    receive {head, Next} -> newest_head(max(Head, Next))
    after 0 -> Head
    end.

%% The compute goes through the process's worker, as every other compute
%% does. Returns the head now computed: `Head', or the previous one when the
%% compute failed (it is asked again next pass).
follow_compute(ProcessID, Head, Computed, Opts) ->
    try
        {ok, Process} = hb_cache:read(ProcessID, Opts),
        hb_ao:resolve(
            Process,
            #{ <<"path">> => <<"compute">>, <<"slot">> => Head },
            Opts#{
                <<"spawn-worker">> => true,
                <<"hashpath">> => ignore,
                <<"cache-control">> => [<<"no-store">>]
            }
        )
    of
        {ok, _} -> Head;
        Other ->
            ?event(warning, {arweave_follow_compute_failed,
                {process, ProcessID}, {slot, Head}, {result, Other}}),
            Computed
    catch Class:Reason ->
        ?event(warning, {arweave_follow_compute_failed, {process, ProcessID},
            {slot, Head}, {class, Class}, {reason, Reason}}),
        Computed
    end.

write_process_assignments(_ProcessID, [], Slot, _Opts) -> {ok, Slot};
write_process_assignments(
        ProcessID,
        [{{Height, Index}, Ordinate} | Rest],
        Slot,
        Opts
    ) ->
    case dev_arweave_scheduler_cache:read_target(ProcessID, Ordinate, Opts) of
        {ok, TXID, _Header} ->
            case write_assignment(ProcessID, Slot, Height, Index, TXID, Opts) of
                ok ->
                    write_process_assignments(
                        ProcessID,
                        Rest,
                        Slot + 1,
                        Opts
                    );
                Error -> Error
            end;
        not_found ->
            {error,
                #{
                    <<"status">> => 500,
                    <<"reason">> => <<"Indexed scheduler target is missing.">>,
                    <<"ordinate">> => Ordinate
                }
            }
    end.

write_assignment(ProcessID, Slot, Height, Index, TXID, Opts) ->
    maybe
        {ok, BlockHash, Timestamp} ?= assignment_provenance(Height, Opts),
        Body = {link, <<"ao:", TXID/binary>>, #{}},
        Assignment =
            #{
                <<"path">> => <<"compute">>,
                <<"data-protocol">> => <<"ao">>,
                <<"variant">> => <<"ao.N.1">>,
                <<"process">> => ProcessID,
                <<"epoch">> => <<"0">>,
                <<"slot">> => Slot,
                <<"block-height">> => Height,
                <<"block-index">> => Index,
                <<"block-hash">> => BlockHash,
                <<"timestamp">> => Timestamp,
                <<"body">> => Body,
                <<"type">> => <<"Assignment">>
            },
        dev_arweave_scheduler_cache:write_assignment(Assignment, Opts)
    end.

%% @doc Bind every assignment to the exact cached canonical block used to
%% order it. Missing or malformed provenance fails closed rather than
%% materializing a slot that independent nodes cannot later audit.
assignment_provenance(Height, Opts) ->
    case dev_arweave_scheduler_cache:read_block(Height, Opts) of
        {ok, Block} ->
            try
                NativeHash = hb_maps:get(<<"indep-hash">>, Block, not_found, Opts),
                Timestamp = hb_util:int(
                    hb_maps:get(<<"timestamp">>, Block, not_found, Opts)
                ),
                true = is_binary(NativeHash),
                true = Timestamp >= 0,
                {ok, canonical_block_hash(NativeHash), Timestamp}
            catch
                _:_ -> assignment_provenance_error(Height)
            end;
        _ -> assignment_provenance_error(Height)
    end.

assignment_provenance_error(Height) ->
    {error,
        #{
            <<"status">> => 500,
            <<"reason">> =>
                <<"Canonical block provenance is unavailable for assignment.">>,
            <<"block-height">> => Height
        }
    }.

canonical_block_hash(NativeHash) when byte_size(NativeHash) =:= 48 ->
    hb_util:encode(NativeHash);
canonical_block_hash(EncodedHash) when byte_size(EncodedHash) =:= 64 ->
    NativeHash = hb_util:decode(EncodedHash),
    48 = byte_size(NativeHash),
    EncodedHash = hb_util:encode(NativeHash),
    EncodedHash.

assignment_provenance_missing_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-provenance">>),
    ok = hb_store:start(Store),
    Opts = #{ <<"store">> => [Store], <<"priv-wallet">> => ar_wallet:new() },
    ?assertMatch(
        {error, #{ <<"block-height">> := 42 }},
        assignment_provenance(42, Opts)
    ),
    {ok, _} = dev_arweave_scheduler_cache:write_block(
        42,
        #{ <<"indep-hash">> => crypto:strong_rand_bytes(48) },
        Opts
    ),
    ?assertMatch(
        {error, #{ <<"block-height">> := 42 }},
        assignment_provenance(42, Opts)
    ),
    ok = hb_store:stop(Store).

%% @doc Fetch and route one transaction at its canonical block ordinate. Every
%% transaction's header is needed: the block's `tx_root' is recomputed from
%% all of them.
index_transaction(Height, Index, TXID, Opts) ->
    maybe
        {ok, TX} ?= fetch_header(TXID, Opts),
        {ok, Targets} ?= message_targets(TXID, TX, Opts),
        Ordinate = ordinate(Height, Index),
        {ok, Height, TX, [{Address, Ordinate, TXID} || Address <- Targets]}
    end.

%% @doc The addresses a verified transaction is a message to. Authenticity
%% and inclusion are checked on the raw header for every transaction; only one
%% that names a target needs a HyperBEAM message form. A header with no such
%% form (Arweave accepts headers `tx@1.0' refuses, e.g. a 3-byte `target') is
%% a message to nobody: a fixed rule over the signed header, the same on every
%% node, and never a reason to stop the index.
message_targets(TXID, TX, Opts) ->
    case transaction_targets(TX) of
        [] -> {ok, []};
        Targets ->
            case message(TXID, TX, Opts) of
                {ok, Header} ->
                    maybe
                        {ok, _} ?=
                            dev_arweave_scheduler_cache:write_header(
                                Header, Opts),
                        {ok, _} ?=
                            dev_arweave_scheduler_cache:write_execution_header(
                                Header, Opts),
                        {ok, Targets}
                    end;
                not_message ->
                    ?event(warning,
                        {arweave_scheduler_unconvertible_message,
                            {tx, TXID}, {targets, Targets}}),
                    {ok, []}
            end
    end.

%% @doc The signed HyperBEAM message of a raw header, when it has one that
%% converts back to the same signed transaction.
message(TXID, TX, Opts) ->
    try hb_message:convert(TX, <<"structured@1.0">>, <<"tx@1.0">>, Opts) of
        Header ->
            case validate_header(TXID, Header, Opts) of
                {ok, Header, _} -> {ok, Header};
                _ -> not_message
            end
    catch
        _:_ -> not_message
    end.

transaction_targets(TX = #tx{ data_size = 0 }) -> targets(TX);
transaction_targets(#tx{}) -> [].

collect_indexed([], Entries) -> {ok, lists:reverse(Entries)};
collect_indexed([{ok, Height, TX, Targets} | Rest], Entries) ->
    collect_indexed(Rest, [{Height, TX, Targets} | Entries]);
collect_indexed([Error | _], _Entries) -> Error.

%% @doc The fixed protocol rollout height. Nodes may override it explicitly,
%% but a persisted index refuses to continue if that value later changes.
from_height(Opts) ->
    hb_util:int(
        hb_opts:get(arweave_scheduler_from, ?DEFAULT_FROM_HEIGHT, Opts)
    ).

%% The pinned `indep_hash' of the block at `from_height/1', as the gateway
%% encodes it; `not_found' when none is configured, which syncs nothing.
from_hash(Opts) ->
    hb_opts:get(arweave_scheduler_from_hash, not_found, Opts).

%% @doc The highest block safe to index. A configured maximum pins the chain
%% frontier and is also useful for deterministic isolated tests.
confirmed_tip(Opts) ->
    maybe
        {ok, Height} ?=
            hb_ao:resolve(
                #{
                    <<"path">> => <<?ARWEAVE_DEVICE/binary, "/current/height">>,
                    <<"include-proofs">> => false
                },
                no_result_cache(fetch_opts(Opts))
            ),
        Confirmed = hb_util:int(Height) - confirmation_depth(Opts),
        case hb_opts:get(arweave_scheduler_max_height, undefined, Opts) of
            undefined -> {ok, Confirmed};
            Max -> {ok, min(Confirmed, hb_util:int(Max))}
        end
    end.

%% @doc The number of verified blocks that must extend a block before it is
%% indexed: 2 is three confirmations.
confirmation_depth(Opts) ->
    hb_util:int(
        hb_opts:get(
            arweave_scheduler_confirmation_depth,
            ?DEFAULT_CONFIRMATION_DEPTH,
            Opts
        )
    ).

%% @doc Read a block this node verified when possible, otherwise fetch and
%% verify it.
fetch_block(Height, Opts) ->
    case dev_arweave_scheduler_cache:read_block(Height, Opts) of
        {ok, Block} -> {ok, Block};
        _ -> fetch_block_remote(Height, Opts)
    end.

fetch_block_remote(Height, Opts) ->
    fetch_block_remote(Height, fetch_attempts(Opts), Opts).

%% @doc Retry transient block transport failures within the worker that owns
%% the fetch, preserving completed work elsewhere in the batch.
fetch_block_remote(Height, Attempts, Opts) ->
    FetchOpts = no_result_cache(fetch_opts(Opts)),
    case hb_ao:resolve(
        #{
            <<"path">> => <<?ARWEAVE_DEVICE/binary, "/block">>,
            <<"block">> => Height,
            <<"include-proofs">> => true,
            <<"cache-control">> => [<<"no-cache">>]
        },
        FetchOpts
    ) of
        {ok, Block} ->
            try verified_block(hb_cache:ensure_all_loaded(Block, FetchOpts), Opts)
            catch
                throw:{necessary_message_not_found, _, _} ->
                    retry_block(Height, incomplete, Attempts, Opts);
                throw:{could_not_read_lazy_link, _, _, _} ->
                    retry_block(Height, incomplete, Attempts, Opts)
            end;
        Failed when Attempts > 1 ->
            retry_block(Height, Failed, Attempts, Opts);
        _ ->
            {error,
                #{
                    <<"status">> => 503,
                    <<"reason">> => <<"Arweave block is not retrievable.">>,
                    <<"block-height">> => Height
                }
            }
    end.

%% @doc A fetched block, kept only if its fields recompute its `indep-hash'.
%% Its proofs are fields of that hash; they are dropped once it is checked.
verified_block(Block, Opts) ->
    Valid =
        try
            ar_block:indep_hash(Block) =:=
                hb_util:decode(maps:get(<<"indep-hash">>, Block))
        catch _:_ -> false
        end,
    case Valid of
        true ->
            {ok,
                hb_maps:without(
                    [<<"poa">>, <<"poa2">>],
                    hb_message:uncommitted(Block, Opts),
                    Opts
                )
            };
        false ->
            {error,
                #{
                    <<"status">> => 502,
                    <<"reason">> =>
                        <<"Arweave block fields do not recompute its ",
                            "indep_hash.">>,
                    <<"block-height">> =>
                        hb_maps:get(<<"height">>, Block, not_found, Opts)
                }
            }
    end.

%% @doc Retry an incomplete or unavailable block after `retry_wait/3'.
retry_block(Height, Failed, Attempts, Opts) when Attempts > 1 ->
    timer:sleep(retry_wait(Failed, Attempts, Opts)),
    fetch_block_remote(Height, Attempts - 1, Opts);
retry_block(Height, _Failed, _Attempts, _Opts) ->
    {error,
        #{
            <<"status">> => 503,
            <<"reason">> => <<"Arweave block is not retrievable.">>,
            <<"block-height">> => Height
        }
    }.

%% @doc The verified raw header of a transaction: a message header this node
%% already admitted, otherwise the gateway's. Either way its signature must
%% reproduce the requested TXID.
fetch_header(TXID, Opts) ->
    case dev_arweave_scheduler_cache:read_header(TXID, Opts) of
        {ok, Header} ->
            case validate_header(TXID, Header, Opts) of
                {ok, _, TX = #tx{ data = <<>> }} -> {ok, TX};
                _ -> fetch_header_remote(TXID, Opts)
            end;
        _ -> fetch_header_remote(TXID, Opts)
    end.

fetch_header_remote(TXID, Opts) ->
    fetch_header_remote(TXID, fetch_attempts(Opts), Opts).

%% @doc Read the gateway's JSON header as the raw `#tx' record it encodes,
%% with no HyperBEAM message conversion: a stranger's header only has to be
%% authentic, not representable. A format-one header carries its data, which
%% its signature commits. Transient transport failures are retried before the
%% batch fails.
fetch_header_remote(TXID, Attempts, Opts) ->
    FetchOpts = fetch_opts(Opts),
    Response =
        best_response(
            hb_http:request(
                #{
                    <<"path">> => <<"/arweave/tx/", TXID/binary>>,
                    <<"method">> => <<"GET">>
                },
                FetchOpts#{
                    <<"cache-control">> => [<<"no-cache">>, <<"no-store">>]
                }
            )
        ),
    case Response of
        {ok, #{ <<"status">> := 200, <<"body">> := Body }} ->
            raw_header(TXID, Body);
        Failed when Attempts > 1 ->
            timer:sleep(retry_wait(Failed, Attempts, Opts)),
            fetch_header_remote(TXID, Attempts - 1, Opts);
        _ ->
            {error,
                #{
                    <<"status">> => 503,
                    <<"reason">> =>
                        <<"Arweave transaction header is not retrievable.">>,
                    <<"tx">> => TXID
                }
            }
    end.

%% @doc A gateway JSON header, kept only if its signature reproduces `TXID'.
raw_header(TXID, Body) ->
    Verified =
        try
            TX = ar_tx:json_struct_to_tx(hb_json:decode(Body)),
            Native = hb_util:native_id(TXID),
            case ar_tx:verify_tx_id(Native, TX) of
                true -> {ok, TX};
                false -> invalid
            end
        catch
            _:_ -> invalid
        end,
    case Verified of
        {ok, _} -> Verified;
        invalid ->
            {error,
                #{
                    <<"status">> => 502,
                    <<"reason">> =>
                        <<"Arweave header signature or TXID is invalid.">>,
                    <<"tx">> => TXID
                }
            }
    end.

%% @doc Return the positive number of attempts allowed per network object.
fetch_attempts(Opts) ->
    max(
        1,
        hb_util:int(
            hb_opts:get(
                arweave_scheduler_fetch_attempts,
                ?DEFAULT_FETCH_ATTEMPTS,
                Opts
            )
        )
    ).

%% @doc The non-negative base delay between network fetch attempts. Nodes
%% configure `arweave-scheduler-fetch-retry-ms'; the older spelling without
%% `-ms' is still read.
fetch_retry_delay(Opts) ->
    max(
        0,
        hb_util:int(
            hb_opts:get(
                arweave_scheduler_fetch_retry_ms,
                hb_opts:get(
                    arweave_scheduler_fetch_retry,
                    ?DEFAULT_FETCH_RETRY_MS,
                    Opts
                ),
                Opts
            )
        )
    ).

%% @doc How long to wait before the next attempt. A gateway that refuses
%% with `retry-after' (arweave.net: 429, 20-30 s) is waited out as asked:
%% asking again sooner is refused again and only extends the refusal. Any
%% other failure backs off exponentially from the base delay. Both are capped.
retry_wait(Failed, Attempts, Opts) ->
    Base = fetch_retry_delay(Opts),
    Retry = max(0, fetch_attempts(Opts) - Attempts),
    Backoff = min(?MAX_BACKOFF_MS, Base * (1 bsl min(Retry, 16))),
    case retry_after(Failed) of
        undefined -> Backoff;
        Seconds -> min(?MAX_RETRY_WAIT_MS, max(Base, Seconds * 1000))
    end.

%% @doc The seconds a refusing gateway asked for, if it asked.
retry_after({error, Response}) when is_map(Response) ->
    case maps:get(<<"status">>, Response, undefined) of
        Status when Status =:= 429; Status =:= 503 ->
            try hb_util:int(maps:get(<<"retry-after">>, Response)) of
                Seconds when Seconds >= 0 -> Seconds;
                _ -> undefined
            catch _:_ -> undefined
            end;
        _ -> undefined
    end;
retry_after(_) -> undefined.

%% @doc Every Arweave read of the scheduler goes to the node's `gateway'
%% (HTTPS in our nodes' config). What it returns is verified, not trusted, so
%% any gateway will do: `arweave-scheduler-gateways' lists several, asked in
%% order until one answers 200. A gateway cooling down after a `429' answers
%% locally at once (`hb_http_gate'), so the next one is asked immediately.
%% Each request asks first the gateway whose paced turn comes soonest
%% (`hb_http_gate:soonest/2'), so the workers spread over every gateway listed
%% and the index reads at the sum of their rates, not the first one's.
fetch_opts(Opts) ->
    Opts#{
        <<"arweave-index-blocks">> => false,
        <<"routes">> => [gateway_route(hb_http_gate:soonest(gateways(Opts), Opts))]
    }.

gateways(Opts) ->
    case hb_opts:get(arweave_scheduler_gateways, [], Opts) of
        [_ | _] = Gateways -> [hb_util:bin(G) || G <- Gateways];
        _ -> [hb_opts:get(gateway, <<"https://arweave.net">>, Opts)]
    end.

gateway_route([Gateway]) ->
    #{
        <<"template">> => <<"^/arweave">>,
        <<"node">> => gateway_node(Gateway)
    };
gateway_route(Gateways) ->
    #{
        <<"template">> => <<"^/arweave">>,
        <<"nodes">> => [gateway_node(G) || G <- Gateways],
        <<"parallel">> => false,
        <<"responses">> => 1,
        <<"stop-after">> => true,
        <<"admissible-status">> => 200
    }.

gateway_node(Gateway) ->
    #{ <<"match">> => <<"^/arweave">>, <<"with">> => Gateway }.

validate_header(TXID, Header, Opts) ->
    try
        TX = hb_message:convert(Header, <<"tx@1.0">>, Opts),
        HeaderTXID = hb_util:human_id(TX#tx.id),
        case
            HeaderTXID =:= TXID andalso
                ar_tx:verify_tx_id(hb_util:native_id(TXID), TX)
        of
            true -> {ok, Header, TX};
            _ ->
                {error,
                    #{
                        <<"status">> => 502,
                        <<"reason">> =>
                            <<"Arweave header signature or TXID is invalid.">>,
                        <<"expected">> => TXID,
                        <<"actual">> => HeaderTXID
                    }
                }
        end
    catch
        _:_ ->
            {error,
                #{
                    <<"status">> => 502,
                    <<"reason">> => <<"Invalid Arweave transaction header.">>,
                    <<"tx">> => TXID
                }
            }
    end.

%% @doc Return the native recipient plus a comma-separated `Assign-To' list.
%% Invalid members and duplicate tag instances contribute no instructed
%% targets; the complete result is deduplicated.
targets(TX) ->
    Native =
        case TX#tx.target of
            Target when is_binary(Target), byte_size(Target) =:= 32 ->
                [hb_util:human_id(Target)];
            _ -> []
        end,
    AssignValues =
        [
            Value
        ||
            {Key, Value} <- TX#tx.tags,
            hb_util_string:lowercase(Key) =:= <<"assign-to">>
        ],
    Assigned =
        case AssignValues of
            [Value] when is_binary(Value) ->
                lists:filtermap(
                    fun canonical_address/1,
                    binary:split(Value, <<",">>, [global])
                );
            _ -> []
        end,
    lists:usort(Native ++ Assigned).

canonical_address(Raw) ->
    Address = trim_ascii(Raw),
    try
        Native = hb_util:native_id(Address),
        case byte_size(Native) =:= 32 andalso hb_util:human_id(Native) =:= Address of
            true -> {true, Address};
            false -> false
        end
    catch
        _:_ -> false
    end.

canonical_process_id(ProcessID) ->
    try canonical_address(hb_util:human_id(ProcessID)) of
        {true, HumanProcessID} -> {ok, HumanProcessID};
        false -> error
    catch
        _:_ -> error
    end.

trim_ascii(<<C, Rest/binary>>)
        when C =:= $\s; C =:= $\t; C =:= $\n; C =:= 11;
             C =:= 12; C =:= $\r ->
    trim_ascii(Rest);
trim_ascii(Bin) -> trim_ascii_right(Bin, byte_size(Bin)).

trim_ascii_right(_, 0) -> <<>>;
trim_ascii_right(Bin, Len) ->
    case binary:at(Bin, Len - 1) of
        C when C =:= $\s; C =:= $\t; C =:= $\n; C =:= 11;
               C =:= 12; C =:= $\r ->
            trim_ascii_right(Bin, Len - 1);
        _ -> binary:part(Bin, 0, Len)
    end.

%% @doc Locate the process transaction's exact canonical block position.
spawn_ordinate(ProcessID, Opts) ->
    TXID = hb_util:human_id(ProcessID),
    maybe
        {ok, Height} ?= transaction_height(TXID, Opts),
        {ok, Block} ?= fetch_block(Height, Opts),
        ok ?= validate_spawn_block_height(Height, Block, Opts),
        {ok, Index} ?=
            find_index(TXID, hb_maps:get(<<"txs">>, Block, [], Opts), 0),
        {ok, Height, Index, ordinate(Height, Index)}
    end.

validate_spawn_block_height(Height, Block, Opts) ->
    case hb_util:int(hb_maps:get(<<"height">>, Block, -1, Opts)) of
        Height -> ok;
        ActualHeight ->
            {error,
                #{
                    <<"status">> => 502,
                    <<"reason">> =>
                        <<"Process status returned the wrong Arweave block.">>,
                    <<"expected">> => Height,
                    <<"actual">> => ActualHeight
                }
            }
    end.

transaction_height(TXID, Opts) ->
    Result =
        hb_http:request(
            #{
                <<"method">> => <<"GET">>,
                <<"path">> => <<"/arweave/tx/", TXID/binary, "/status">>
            },
            no_result_cache(fetch_opts(Opts))
        ),
    case best_response(Result) of
        {ok, Response} ->
            Status =
                hb_json:decode(
                    hb_maps:get(<<"body">>, Response, <<"{}">>, Opts)
                ),
            case hb_maps:get(<<"block_height">>, Status, undefined, Opts) of
                undefined -> unconfirmed_process(TXID);
                Height -> {ok, hb_util:int(Height)}
            end;
        _ -> unconfirmed_process(TXID)
    end.

find_index(_TXID, [], _Index) ->
    {error,
        #{
            <<"status">> => 502,
            <<"reason">> =>
                <<"Process TXID is absent from its reported Arweave block.">>
        }
    };
find_index(TXID, [Candidate | Rest], Index) ->
    case hb_util:human_id(Candidate) of
        TXID -> {ok, Index};
        _ -> find_index(TXID, Rest, Index + 1)
    end.

unconfirmed_process(TXID) ->
    {error,
        #{
            <<"status">> => 404,
            <<"reason">> => <<"Process is not yet confirmed on Arweave.">>,
            <<"process">> => TXID
        }
    }.

best_response({error, {no_viable_responses, Responses}}) ->
    best_response(Responses);
best_response([]) -> {error, no_viable_responses};
best_response(Responses) when is_list(Responses) ->
    hd(
        lists:sort(
            fun({_, A}, {_, B}) ->
                response_status(A) =< response_status(B)
            end,
            Responses
        )
    );
best_response(Response) -> Response.

response_status(Response) when is_map(Response) ->
    maps:get(<<"status">>, Response, 999);
response_status(_) -> 999.

validate_block(Height, State, Block, Opts) ->
    ActualHeight = hb_util:int(hb_maps:get(<<"height">>, Block, -1, Opts)),
    Previous = hb_maps:get(<<"previous-block">>, Block, not_found, Opts),
    % The first block is the pinned anchor itself; every later one extends
    % the block before it.
    Extends =
        case hb_maps:get(<<"block-hash">>, State, not_found, Opts) of
            not_found ->
                Pinned = hb_maps:get(<<"from-hash">>, State, not_found, Opts),
                Pinned =/= not_found andalso
                    hb_maps:get(<<"indep-hash">>, Block, not_found, Opts) =:= Pinned;
            ExpectedPrevious -> Previous =:= ExpectedPrevious
        end,
    case {ActualHeight =:= Height, Extends} of
        {true, true} -> ok;
        {false, _} ->
            {error,
                #{
                    <<"status">> => 502,
                    <<"reason">> => <<"Arweave block height mismatch.">>,
                    <<"expected">> => Height,
                    <<"actual">> => ActualHeight
                }
            };
        {true, false} ->
            {error,
                #{
                    <<"status">> => 409,
                    <<"reason">> =>
                        <<"Arweave block does not extend the indexed chain.">>,
                    <<"block-height">> => Height
                }
            }
    end.

%% @doc Canonical, lossless transaction position within the weave.
ordinate(Height, Index) ->
    <<(integer_to_binary(Height))/binary, "-", (integer_to_binary(Index))/binary>>.

parse_ordinate(Ordinate) ->
    case binary:split(Ordinate, <<"-">>, [global]) of
        [Height, Index] ->
            try
                Position = {binary_to_integer(Height), binary_to_integer(Index)},
                case Position of
                    {H, I} when H >= 0, I >= 0 -> {ok, Position};
                    _ -> error
                end
            catch _:_ -> error
            end;
        _ -> error
    end.

no_result_cache(Opts) ->
    Opts#{
        <<"hashpath">> => ignore,
        <<"cache-control">> => [<<"no-cache">>, <<"no-store">>]
    }.

%% @doc Run one scheduler-store task at a time through a node-local worker.
%% Global synchronization and each process have separate names, so one slow
%% process initialization does not block unrelated schedules. Process workers
%% retire when idle, while the global worker retains its recent sync state.
%% Unexpected task failures terminate the worker and surface to queued callers.
exclusive(Name, Fun) ->
    exclusive(Name, Fun, infinity).

exclusive(Name, Fun, IdleTimeout) ->
    Runner =
        hb_name:singleton(
            Name,
            fun() ->
                try runner(undefined, IdleTimeout)
                after hb_name:unregister(Name)
                end
            end
        ),
    Monitor = erlang:monitor(process, Runner),
    Runner ! {run, self(), Monitor, Fun},
    receive
        {ran, Monitor, Result} ->
            erlang:demonitor(Monitor, [flush]),
            Result;
        {'DOWN', Monitor, process, Runner, Reason}
                when Reason =:= normal; Reason =:= noproc ->
            exclusive(Name, Fun, IdleTimeout);
        {'DOWN', Monitor, process, Runner, Reason} ->
            exit({arweave_scheduler_sync_runner_down, Reason})
    end.

runner(State, IdleTimeout) ->
    receive
        {run, Caller, Ref, Fun} ->
            {Result, NewState} = Fun(State),
            Caller ! {ran, Ref, Result},
            runner(NewState, IdleTimeout)
    after IdleTimeout ->
        ok
    end.

scheduler_store(Opts) ->
    hb_opts:get(
        store,
        no_viable_store,
        dev_arweave_scheduler_cache:opts(Opts)
    ).

%%% Tests

targets_test() ->
    Native = crypto:strong_rand_bytes(32),
    NativeAddress = hb_util:human_id(Native),
    A = hb_util:human_id(crypto:strong_rand_bytes(32)),
    B = hb_util:human_id(crypto:strong_rand_bytes(32)),
    TX =
        #tx{
            target = Native,
            tags =
                [
                    {<<"Assign-To">>,
                        <<11, 12, " ", A/binary, ",", B/binary, ",,",
                            A/binary, ",", NativeAddress/binary,
                            ",invalid \t\r\n", 11, 12>>}
                ]
        },
    ?assertEqual(
        lists:usort([NativeAddress, A, B]),
        targets(TX)
    ),
    ?assertEqual(
        [NativeAddress],
        targets(
            TX#tx{
                tags =
                    [
                        {<<"Assign-To">>, A},
                        {<<"assign-to">>, B}
                    ]
            }
        )
    ),
    ?assertEqual([], transaction_targets(TX#tx{ data_size = 1 })),
    ?assertEqual({ok, A}, canonical_process_id(A)),
    ?assertEqual(error, canonical_process_id(<<"not-a-process">>)).

binary_tag_names_test() ->
    Native = crypto:strong_rand_bytes(32),
    NativeAddress = hb_util:human_id(Native),
    Assigned = hb_util:human_id(crypto:strong_rand_bytes(32)),
    lists:foreach(
        fun(Key) ->
            TX = #tx{
                target = Native,
                tags = [{Key, Assigned}, {<<"AsSiGn-To">>, Assigned}]
            },
            ?assertEqual(lists:usort([NativeAddress, Assigned]), targets(TX))
        end,
        [<<224, 17>>, <<"assign-to", 0>>, <<"a", 16#C5, 16#BF, "sign-to">> |
            [<<Byte>> || Byte <- lists:seq(0, 255)]]
    ).

ordinate_test() ->
    ?assertEqual(<<"1966084-23">>, ordinate(1966084, 23)),
    ?assertEqual({ok, {1966084, 23}}, parse_ordinate(<<"1966084-23">>)),
    ?assertEqual(error, parse_ordinate(<<"1966084">>)),
    ?assertEqual(error, parse_ordinate(<<"-1-2">>)).

singleton_serialization_test() ->
    Name = {?MODULE, test, make_ref()},
    Parent = self(),
    Run =
        fun() ->
            Result =
                exclusive(
                    Name,
                    fun(State) ->
                        Count = case State of undefined -> 0; _ -> State end,
                        {{ok, Count}, Count + 1}
                    end
                ),
            Parent ! {complete, Result}
        end,
    _ = [spawn(Run) || _ <- lists:seq(1, 12)],
    Results = [receive {complete, {ok, N}} -> N end || _ <- lists:seq(1, 12)],
    ?assertEqual(lists:seq(0, 11), lists:sort(Results)),
    stop_test_runner(Name).

idle_worker_retirement_test() ->
    Name = {?MODULE, test, make_ref()},
    ?assertEqual(
        {ok, complete},
        exclusive(Name, fun(_State) -> {{ok, complete}, undefined} end, 1)
    ),
    ?assert(
        hb_util:wait_until(fun() -> hb_name:lookup(Name) =:= undefined end, 100)
    ).

public_process_path_test() ->
    Store =
        hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-public">>),
    ok = hb_store:start(Store),
    Opts =
        #{
            <<"store">> => [Store],
            <<"arweave-scheduler-from">> => 100,
            <<"arweave-scheduler-sync-interval">> => 10000,
            <<"priv-wallet">> => ar_wallet:new()
        },
    ProcessID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Global = #{ <<"from">> => 100, <<"to">> => 101 },
    ProcessState =
        #{
            <<"process">> => ProcessID,
            <<"spawn-ordinate">> => <<"100-0">>,
            <<"synced-to">> => 101,
            <<"next-slot">> => 1
        },
    {ok, _} = dev_arweave_scheduler_cache:write_global(Global, Opts),
    {ok, _} =
        dev_arweave_scheduler_cache:write_process(
            ProcessID, ProcessState, Opts
        ),
    SyncName = {?MODULE, sync, scheduler_store(Opts)},
    ?assertEqual(
        {ok, seeded},
        exclusive(
            SyncName,
            fun(_Cached) ->
                {
                    {ok, seeded},
                    {erlang:monotonic_time(millisecond), Global, []}
                }
            end
        )
    ),
    ?assertEqual({ok, ProcessState}, process(ProcessID, Opts)),
    stop_test_runner(SyncName),
    stop_test_runner(
        {?MODULE, process, scheduler_store(Opts), ProcessID}
    ),
    ok = hb_store:stop(Store).

stop_test_runner(Name) ->
    case hb_name:lookup(Name) of
        undefined -> ok;
        Runner ->
            exit(Runner, kill),
            hb_name:unregister(Name)
    end.

block_validation_test() ->
    State = #{ <<"block-hash">> => <<"previous">> },
    Block =
        #{
            <<"height">> => 101,
            <<"previous-block">> => <<"previous">>,
            <<"indep-hash">> => <<"one">>
        },
    ?assertEqual(ok, validate_block(101, State, Block, #{})),
    ?assertMatch({error, _}, validate_block(100, State, Block, #{})),
    ?assertMatch(
        {error, _},
        validate_block(
            101,
            State,
            Block#{ <<"previous-block">> => <<"other">> },
            #{}
        )
    ),
    NextBlock =
        #{
            <<"height">> => 102,
            <<"previous-block">> => <<"one">>,
            <<"indep-hash">> => <<"two">>
        },
    ?assertEqual(
        {ok,
            #{
                <<"to">> => 102,
                <<"block-hash">> => <<"two">>
            }
        },
        validate_blocks([{101, Block}, {102, NextBlock}], State, #{})
    ),
    ?assertMatch(
        {error, _},
        validate_blocks(
            [
                {101, Block},
                {102, NextBlock#{ <<"previous-block">> => <<"wrong">> }}
            ],
            State,
            #{}
        )
    ).

block_cache_refresh_test_() ->
    {timeout, 60,
        fun() ->
            Stores = [hb_test_utils:test_store(hb_store_volatile)
                || _ <- lists:seq(1, 3)],
            lists:foreach(fun hb_store:start/1, Stores),
            [Ambient, Blocks, Scheduler] = Stores,
            Opts = no_result_cache(#{
                <<"store">> => [Ambient],
                <<"arweave-block-store">> => [Blocks],
                <<"scheduler-store">> => [Scheduler],
                <<"gateway">> => <<"http://chain-3.arweave.xyz:1984">>,
                <<"arweave-scheduler-fetch-attempts">> => 1
            }),
            Height = 2003806,
            Req = #{ <<"path">> => <<"~arweave@2.9/block">>,
                <<"block">> => Height, <<"include-proofs">> => false },
            try
                {ok, Canonical} = fetch_block(Height, Opts),
                ?assertNot(hb_maps:is_key(<<"poa">>, Canonical, Opts)),
                ?assertNot(hb_maps:is_key(<<"poa2">>, Canonical, Opts)),
                Orphan = Canonical#{ <<"indep-hash">> =>
                    <<"kOJgXHI4xd7gTjHGg5j9OimYygCIGyGrenmcGimIeR3jxBLZKXA9V2TKxP7J1V2v">> },
                ?assertNotEqual(Orphan, Canonical),
                BlockOpts = Opts#{ <<"store">> => [Blocks] },
                {ok, OrphanID} = hb_cache:write(Orphan, BlockOpts),
                ok = hb_cache:link(OrphanID,
                    <<"~arweave@2.9/block/height/2003806">>, BlockOpts),
                {ok, Cached} = hb_ao:resolve(Req, Opts),
                ?assertEqual(Orphan, hb_cache:ensure_all_loaded(Cached, Opts)),
                ?assertEqual({ok, Canonical}, fetch_block(Height, Opts)),
                {ok, _} = dev_arweave_scheduler_cache:write_block(
                    Height, Canonical, Opts
                ),
                Offline = Opts#{ <<"gateway">> => <<"http://127.0.0.1:1">>,
                    <<"routes">> => [] },
                ?assertEqual({ok, Canonical}, fetch_block(Height, Offline)),
                {ok, Refreshed} = hb_ao:resolve(
                    Req#{ <<"cache-control">> => [<<"no-cache">>] },
                    (fetch_opts(Opts))#{ <<"arweave-index-blocks">> => true }
                ),
                ?assertEqual(Canonical,
                    hb_cache:ensure_all_loaded(Refreshed, Opts)),
                {ok, Stored} = hb_ao:resolve(
                    Req#{ <<"cache-control">> => [<<"only-if-cached">>] },
                    Offline
                ),
                ?assertEqual(Canonical,
                    hb_cache:ensure_all_loaded(Stored, Opts)),
                ?assertEqual({error, not_found}, hb_ao:resolve(
                    Req#{ <<"cache-control">> =>
                        [<<"no-cache">>, <<"only-if-cached">>] }, Offline
                )),
                {ok, Confirmed} = confirmed_tip(Opts),
                ?assert(Confirmed > Height)
            after
                lists:foreach(fun hb_store:stop/1, Stores)
            end
        end}.

unparseable_types_header_indexing_test_() ->
    {timeout, 60,
        fun() ->
            Store = hb_test_utils:test_store(hb_store_volatile),
            ok = hb_store:start(Store),
            Opts = #{
                <<"store">> => [Store],
                <<"scheduler-store">> => [Store],
                <<"gateway">> => <<"https://arweave.net">>,
                <<"arweave-scheduler-fetch-attempts">> => 1
            },
            try
                % Each header's `ao-types' is `from-process="integer"', which
                % does not parse. The header is read with no types applied, and
                % its target is indexed.
                lists:foreach(
                    fun(TXID) ->
                        ?assertMatch(
                            {ok, 1, #tx{}, [_ | _]},
                            index_transaction(1, 0, TXID, Opts)
                        )
                    end,
                    [
                        <<"gbNWU2YAM9N8sxx4CGtOcmBcwgk7h_o7zgHthnP9GW0">>,
                        <<"lZhsB-RXx5IP04sX17LlsfbGAX-FZJ19q-iKv41gbQg">>,
                        <<"dZ048pvZ1Osx8Kqi90uah-z1TF7GI_1I-UGt_ujpHow">>
                    ]
                ),
                ?assertEqual(
                    {error, not_found},
                    collect_indexed([{ok, 1, #tx{}, []}, {error, not_found}], [])
                )
            after
                hb_store:stop(Store)
            end
        end}.

format_one_data_verification_test_() ->
    {timeout, 60,
        fun() ->
            Store =
                hb_test_utils:test_store(
                    hb_store_volatile,
                    <<"ar-sched-format-one">>
                ),
            ok = hb_store:start(Store),
            Opts =
                #{
                    <<"store">> => [Store],
                    <<"scheduler-store">> => [Store],
                    <<"gateway">> => <<"https://arweave.net">>,
                    <<"arweave-scheduler-fetch-attempts">> => 1,
                    <<"priv-wallet">> => ar_wallet:new()
                },
            TXID = <<"bxjwGJjTYxOrZbrB5IhniCMwRkK_v0H3ddbz035LRn8">>,
            {ok, TX} = fetch_header(TXID, Opts),
            ?assertEqual(1, TX#tx.format),
            ?assertEqual(304801, TX#tx.data_size),
            ?assertEqual(TX#tx.data_size, byte_size(TX#tx.data)),
            ?assert(ar_tx:verify_tx_id(hb_util:native_id(TXID), TX)),
            ok = hb_store:stop(Store)
        end}.

%% A signed format-2 header with no data, a native `target' and an
%% `Assign-To' tag, as the gateway's JSON.
signed_header(Target, AssignTo) ->
    TX =
        ar_tx:sign(
            #tx{
                format = 2,
                anchor = crypto:strong_rand_bytes(32),
                target = Target,
                tags = [{<<"Assign-To">>, AssignTo}],
                reward = 1,
                data_size = 0
            },
            ar_wallet:new()
        ),
    {hb_util:human_id(TX#tx.id), hb_json:encode(ar_tx:tx_to_json_struct(TX))}.

%% Arweave admits any `target' of up to 32 bytes; `tx@1.0' only 0 or 32. A
%% header with a 3-byte `target' verifies, has no message form, and addresses
%% nobody, even with an `Assign-To' naming a process. The same header with a
%% 32-byte `target' is a message to both.
unconvertible_message_is_addressed_to_nobody_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-odd">>),
    ok = hb_store:start(Store),
    Opts = #{ <<"store">> => [Store] },
    Process = hb_util:human_id(crypto:strong_rand_bytes(32)),
    try
        {OddID, OddJSON} = signed_header(<<1, 2, 3>>, Process),
        {ok, Odd} = raw_header(OddID, OddJSON),
        ?assertEqual([Process], transaction_targets(Odd)),
        ?assertEqual(not_message, message(OddID, Odd, Opts)),
        ?assertEqual({ok, []}, message_targets(OddID, Odd, Opts)),
        ?assertNotMatch({ok, _},
            dev_arweave_scheduler_cache:read_header(OddID, Opts)),
        ?assertMatch({error, #{ <<"status">> := 422 }},
            process_message(OddID, Odd, Opts)),
        Native = crypto:strong_rand_bytes(32),
        {ID, JSON} = signed_header(Native, Process),
        {ok, TX} = raw_header(ID, JSON),
        Targets = lists:usort([hb_util:human_id(Native), Process]),
        ?assertEqual({ok, Targets}, message_targets(ID, TX, Opts)),
        ?assertMatch({ok, _}, dev_arweave_scheduler_cache:read_header(ID, Opts)),
        % A header that does not reproduce its TXID is refused, not skipped.
        ?assertMatch({error, #{ <<"status">> := 502 }}, raw_header(OddID, JSON))
    after
        hb_store:stop(Store)
    end.

%% Block 2041444 holds `dACyhKIttr3mYXDdcI1xFdJ4NjvTtmfmq1ox4_0fQSI', an
%% ArDrive bundle whose JSON `target' is the string "null": base64url for
%% three bytes. It verifies and is in the block, and `tx@1.0' refuses it. The
%% index passes over it and reaches the block.
real_unconvertible_header_indexed_test_() ->
    {timeout, 60, fun real_unconvertible_header_indexed/0}.

real_unconvertible_header_indexed() ->
    Headers = hb_json:decode(fixture(<<"2041444-txs">>)),
    Odd = <<"dACyhKIttr3mYXDdcI1xFdJ4NjvTtmfmq1ox4_0fQSI">>,
    [OddHeader] = [H || H = #{ <<"id">> := ID } <- Headers, ID =:= Odd],
    {ok, OddTX} = raw_header(Odd, hb_json:encode(OddHeader)),
    ?assertEqual(<<158, 233, 101>>, OddTX#tx.target),
    ?assertThrow({invalid_field, target, _},
        hb_message:convert(OddTX, <<"structured@1.0">>, <<"tx@1.0">>, #{})),
    Block = fixture(<<"2041444">>),
    Files =
        maps:from_list(
            [
                {<<"block/height/2041444">>, Block},
                {<<"block/current">>, Block}
            |
                [
                    {<<"tx/", ID/binary>>, hb_json:encode(H)}
                ||
                    H = #{ <<"id">> := ID } <- Headers
                ]
            ]
        ),
    {Handle, URL} = fixture_gateway(Files),
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-2041444">>),
    ok = hb_store:start(Store),
    Opts = #{
        <<"store">> => [Store],
        <<"gateway">> => URL,
        <<"arweave-scheduler-from">> => 2041444,
        <<"arweave-scheduler-from-hash">> =>
            maps:get(<<"indep-hash">>, fixture_block(2041444)),
        <<"arweave-scheduler-confirmation-depth">> => 0,
        <<"arweave-scheduler-block-batch">> => 1,
        <<"arweave-scheduler-fetch-attempts">> => 1
    },
    try
        ?assertMatch({ok, #{ <<"to">> := 2041444 }, _},
            do_sync(not_found, [], Opts)),
        ?assertMatch({ok, #{ <<"to">> := 2041444 }},
            dev_arweave_scheduler_cache:read_global(Opts))
    after
        hb_store:stop(Store),
        hb_mock_server:stop(Handle)
    end.

target_listing_failure_does_not_advance_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-list">>),
    ok = hb_store:start(Store),
    ProcessID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    State =
        #{
            <<"process">> => ProcessID,
            <<"spawn-ordinate">> => <<"100-0">>,
            <<"synced-to">> => 100,
            <<"next-slot">> => 1
        },
    Restricted = Store#{ <<"access">> => [<<"write">>] },
    ?assertEqual(
        {error, not_found},
        materialize_targets(
            ProcessID,
            State,
            #{ <<"to">> => 101 },
            #{ <<"store">> => [Restricted] }
        )
    ),
    ok = hb_store:stop(Store).

%% @doc Materialization filters at the exact spawn ordinate, sorts numeric
%% positions, writes dense slots, and is deterministic when replayed.
%% A materialization hands its new head to the process's one follower, from
%% options that compute with workers, and starts nothing from options that do
%% not (a bridge replica's). It used to spawn a compute for every call, under
%% the caller's options: twenty calls here were twenty computes.
compute_on_schedule_is_the_followers_test() ->
    ProcessID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Name = {?MODULE, follower, ProcessID},
    ok = hb_name:register(Name, self()),
    Me = self(),
    Tracer = spawn(fun() -> trace_collector([], Me) end),
    erlang:trace(self(), true, [procs, {tracer, Tracer}]),
    try
        Replica =
            #{
                <<"process-workers">> => false,
                <<"spawn-worker">> => false,
                <<"process-worker-spawn">> => false
            },
        Off = #{ <<"process-compute-on-schedule">> => false },
        Node = #{},
        Slots = lists:seq(1, 10),
        [ ok = compute_on_schedule(ProcessID, S, S + 3, Replica) || S <- Slots ],
        ok = compute_on_schedule(ProcessID, 1, 9, Off),
        [ ok = compute_on_schedule(ProcessID, S, S + 3, Node) || S <- Slots ],
        ok = compute_on_schedule(ProcessID, 5, 5, Node),
        erlang:trace(self(), false, [procs]),
        ?assertEqual([ S + 2 || S <- Slots ], heads()),
        Tracer ! stop,
        Spawned =
            receive {Tracer, Events} -> [ E || E = {trace, _, spawn, _, _} <- Events ]
            after 5000 -> timeout
            end,
        ?assertEqual([], Spawned)
    after
        hb_name:unregister(Name)
    end.

heads() ->
    receive {head, Head} -> [Head | heads()]
    after 0 -> []
    end.

trace_collector(Events, Parent) ->
    receive
        stop -> Parent ! {self(), lists:reverse(Events)};
        Event -> trace_collector([Event | Events], Parent)
    end.

sparse_materialization_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-sync">>),
    ok = hb_store:start(Store),
    Opts = #{ <<"store">> => [Store], <<"priv-wallet">> => ar_wallet:new() },
    ProcessID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    HeaderA = hb_message:commit(#{ <<"message">> => <<"a">> }, Opts),
    HeaderB = hb_message:commit(#{ <<"message">> => <<"b">> }, Opts),
    TXIDA = hb_util:human_id(hb_message:id(HeaderA, signed, Opts)),
    TXIDB = hb_util:human_id(hb_message:id(HeaderB, signed, Opts)),
    {ok, _} = dev_arweave_scheduler_cache:write_header(HeaderA, Opts),
    {ok, _} = dev_arweave_scheduler_cache:write_header(HeaderB, Opts),
    Hash100 = crypto:strong_rand_bytes(48),
    Hash101 = hb_util:encode(crypto:strong_rand_bytes(48)),
    {ok, _} = dev_arweave_scheduler_cache:write_block(
        100,
        #{ <<"height">> => 100, <<"indep-hash">> => Hash100,
            <<"timestamp">> => 1700000000 },
        Opts
    ),
    {ok, _} = dev_arweave_scheduler_cache:write_block(
        101,
        #{ <<"height">> => 101, <<"indep-hash">> => Hash101,
            <<"timestamp">> => 1700000120 },
        Opts
    ),
    ok =
        dev_arweave_scheduler_cache:write_target(
            ProcessID,
            <<"101-0">>,
            TXIDB,
            Opts
        ),
    ok =
        dev_arweave_scheduler_cache:write_target(
            ProcessID,
            <<"100-0">>,
            TXIDA,
            Opts
        ),
    ok =
        dev_arweave_scheduler_cache:write_target(
            ProcessID,
            <<"100-10">>,
            TXIDB,
            Opts
        ),
    ok =
        dev_arweave_scheduler_cache:write_target(
            ProcessID,
            <<"100-2">>,
            TXIDA,
            Opts
        ),
    State =
        #{
            <<"process">> => ProcessID,
            <<"spawn-ordinate">> => <<"100-1">>,
            <<"synced-to">> => 99,
            <<"next-slot">> => 1
        },
    Global =
        #{ <<"from">> => 100, <<"to">> => 101, <<"block-hash">> => TXIDB },
    {ok, NewState} = materialize_targets(ProcessID, State, Global, Opts),
    ?assertEqual(4, hb_maps:get(<<"next-slot">>, NewState, Opts)),
    ?assertEqual(101, hb_maps:get(<<"synced-to">>, NewState, Opts)),
    {ok, Assignment1} =
        dev_arweave_scheduler_cache:read_assignment(ProcessID, 1, Opts),
    {ok, Assignment2} =
        dev_arweave_scheduler_cache:read_assignment(ProcessID, 2, Opts),
    {ok, Assignment3} =
        dev_arweave_scheduler_cache:read_assignment(ProcessID, 3, Opts),
    ?assertEqual(100, hb_maps:get(<<"block-height">>, Assignment1, Opts)),
    ?assertEqual(2, hb_maps:get(<<"block-index">>, Assignment1, Opts)),
    ?assertEqual(
        hb_util:encode(Hash100),
        hb_maps:get(<<"block-hash">>, Assignment1, Opts)
    ),
    ?assertEqual(1700000000, hb_maps:get(<<"timestamp">>, Assignment1, Opts)),
    ?assertEqual(100, hb_maps:get(<<"block-height">>, Assignment2, Opts)),
    ?assertEqual(10, hb_maps:get(<<"block-index">>, Assignment2, Opts)),
    ?assertEqual(
        hb_util:encode(Hash100),
        hb_maps:get(<<"block-hash">>, Assignment2, Opts)
    ),
    ?assertEqual(1700000000, hb_maps:get(<<"timestamp">>, Assignment2, Opts)),
    ?assertEqual(101, hb_maps:get(<<"block-height">>, Assignment3, Opts)),
    ?assertEqual(0, hb_maps:get(<<"block-index">>, Assignment3, Opts)),
    ?assertEqual(
        Hash101,
        hb_maps:get(<<"block-hash">>, Assignment3, Opts)
    ),
    ?assertEqual(1700000120, hb_maps:get(<<"timestamp">>, Assignment3, Opts)),
    AssignmentIDs =
        [
            hb_message:id(Assignment1, signed, Opts),
            hb_message:id(Assignment2, signed, Opts),
            hb_message:id(Assignment3, signed, Opts)
        ],
    {ok, ReplayState} = materialize_targets(ProcessID, State, Global, Opts),
    ?assertEqual(NewState, ReplayState),
    {ok, Replay1} =
        dev_arweave_scheduler_cache:read_assignment(ProcessID, 1, Opts),
    {ok, Replay2} =
        dev_arweave_scheduler_cache:read_assignment(ProcessID, 2, Opts),
    {ok, Replay3} =
        dev_arweave_scheduler_cache:read_assignment(ProcessID, 3, Opts),
    ?assertEqual(
        AssignmentIDs,
        [
            hb_message:id(Replay1, signed, Opts),
            hb_message:id(Replay2, signed, Opts),
            hb_message:id(Replay3, signed, Opts)
        ]
    ),
    ?assertEqual(
        {ok, NewState},
        materialize_targets(ProcessID, NewState, Global, Opts)
    ),
    ?assertEqual(
        {ok, NewState},
        materialize_targets(
            ProcessID,
            NewState,
            Global#{ <<"to">> => 100 },
            Opts
        )
    ),
    ok = hb_store:stop(Store).

%%% Verified ordering. The vectors are real blocks 2002970-2002972 from
%%% arweave.net, with the `chunk' and `unpacked_chunk' of their proofs removed
%%% (neither is a field of the hash), and the signed headers of the 78
%%% transactions of block 2002970.

fixture(Name) ->
    {ok, Body} = file:read_file(<<"test/arweave-blocks/", Name/binary, ".json">>),
    Body.

fixture_block(Height) ->
    ar_block:block_message(fixture(integer_to_binary(Height)), #{}).

fixture_headers() -> hb_json:decode(fixture(<<"2002970-txs">>)).

%% A changed block with its `indep-hash' recomputed: what a dishonest gateway
%% can mint, since the miner's proof of work is not checked here.
rehashed(Block) ->
    Block#{ <<"indep-hash">> => hb_util:encode(ar_block:indep_hash(Block)) }.

rehashed_json(Body, Changes) ->
    JSON = maps:merge(hb_json:decode(Body), Changes),
    Hash = ar_block:indep_hash(ar_block:block_message(hb_json:encode(JSON), #{})),
    hb_json:encode(JSON#{ <<"indep_hash">> => hb_util:encode(Hash) }).

real_block_indep_hash_test() ->
    Heights = [2002970, 2002971, 2002972],
    Anchored = #{ <<"from-hash">> => maps:get(<<"indep-hash">>, fixture_block(2002970)) },
    Chain =
        [
            begin
                Block = fixture_block(Height),
                ?assertEqual(
                    hb_util:decode(maps:get(<<"indep-hash">>, Block)),
                    ar_block:indep_hash(Block)
                ),
                {ok, Verified} = verified_block(Block, #{}),
                ?assertNot(maps:is_key(<<"poa">>, Verified)),
                {Height, Verified}
            end
        ||
            Height <- Heights
        ],
    ?assertMatch(
        {ok, #{ <<"to">> := 2002972 }},
        validate_blocks(Chain, Anchored, #{})
    ),
    % Out of order, the same blocks do not form a chain.
    [First, Second, Third] = Chain,
    ?assertMatch({error, _}, validate_blocks([First, Third, Second], Anchored, #{})),
    % Without the pinned anchor, or from another one, nothing is a chain.
    ?assertMatch({error, _}, validate_blocks(Chain, #{}, #{})),
    ?assertMatch({error, _},
        validate_blocks(Chain, #{ <<"from-hash">> => maps:get(<<"indep-hash">>,
            fixture_block(2002971)) }, #{})).

%% A gateway that drops a transaction and rehashes the chain from the anchor
%% height on forges a self-consistent chain; the pinned anchor refuses it.
forged_chain_from_anchor_refused_test() ->
    B70 = fixture_block(2002970),
    [_Dropped | TXs] = maps:get(<<"txs">>, B70),
    F70 = rehashed(B70#{ <<"txs">> => TXs }),
    F71 = rehashed((fixture_block(2002971))#{
        <<"previous-block">> => maps:get(<<"indep-hash">>, F70) }),
    F72 = rehashed((fixture_block(2002972))#{
        <<"previous-block">> => maps:get(<<"indep-hash">>, F71) }),
    Forged = [ {H, element(2, {ok, _} = verified_block(B, #{}))}
        || {H, B} <- [{2002970, F70}, {2002971, F71}, {2002972, F72}] ],
    Pinned = #{ <<"from-hash">> => maps:get(<<"indep-hash">>, B70) },
    ?assertMatch({error, #{ <<"status">> := 409 }}, validate_blocks(Forged, Pinned, #{})).

wrong_indep_hash_test() ->
    Block = fixture_block(2002970),
    [TX1, TX2 | TXs] = maps:get(<<"txs">>, Block),
    lists:foreach(
        fun(Tampered) ->
            ?assertMatch(
                {error, #{ <<"status">> := 502 }},
                verified_block(Tampered, #{})
            )
        end,
        [
            Block#{ <<"timestamp">> => maps:get(<<"timestamp">>, Block) + 1 },
            Block#{ <<"txs">> => [TX2, TX1 | TXs] },
            Block#{ <<"txs">> => [TX2 | TXs] },
            Block#{ <<"indep-hash">> =>
                maps:get(<<"indep-hash">>, fixture_block(2002971)) },
            maps:remove(<<"poa">>, Block)
        ]
    ).

real_block_tx_root_test() ->
    Block = fixture_block(2002970),
    TXs = [ar_tx:json_struct_to_tx(Header) || Header <- fixture_headers()],
    ?assertEqual(78, length(TXs)),
    ?assert(lists:all(fun(TX) -> ar_tx:verify_tx_id(TX#tx.id, TX) end, TXs)),
    ?assertEqual(
        maps:get(<<"txs">>, Block),
        [hb_util:encode(TX#tx.id) || TX <- TXs]
    ),
    Entries = fun(List) -> [{2002970, TX, []} || TX <- List] end,
    ?assertEqual(ok, verify_tx_roots([{2002970, Block}], Entries(TXs), #{})),
    [Dropped | Kept] = TXs,
    Foreign = Dropped#tx{ data_root = crypto:strong_rand_bytes(32) },
    % A transaction missing from the block, or one the block's tx_root does
    % not commit to.
    ?assertMatch(
        {error, #{ <<"block-height">> := 2002970 }},
        verify_tx_roots([{2002970, Block}], Entries(Kept), #{})
    ),
    ?assertMatch(
        {error, #{ <<"block-height">> := 2002970 }},
        verify_tx_roots([{2002970, Block}], Entries([Foreign | Kept]), #{})
    ),
    % A minted block whose hash holds but whose tx_root is not its
    % transactions'.
    Forged = rehashed(Block#{ <<"tx-root">> =>
        hb_util:encode(crypto:strong_rand_bytes(32)) }),
    {ok, ForgedVerified} = verified_block(Forged, #{}),
    ?assertMatch(
        {error, _},
        verify_tx_roots([{2002970, ForgedVerified}], Entries(TXs), #{})
    ).

%% A gateway answering `/block/current', `/block/height/<n>' and `/tx/<id>'
%% from `Files', and 404 for anything else.
fixture_gateway(Files) ->
    {ok, URL, Handle} =
        hb_mock_server:start(
            [
                {"/[...]", gateway,
                    fun(#{ <<"path">> := <<"/", Path/binary>> }) ->
                        case maps:find(Path, Files) of
                            {ok, Body} -> {200, Body};
                            error -> {404, <<>>}
                        end
                    end}
            ]
        ),
    {Handle, URL}.

honest_files() ->
    Blocks =
        maps:from_list(
            [
                {<<"block/height/", (integer_to_binary(H))/binary>>,
                    fixture(integer_to_binary(H))}
            ||
                H <- [2002970, 2002971, 2002972]
            ]
        ),
    Headers =
        maps:from_list(
            [
                {<<"tx/", (maps:get(<<"id">>, Header))/binary>>,
                    hb_json:encode(Header)}
            ||
                Header <- fixture_headers()
            ]
        ),
    maps:merge(
        Blocks#{ <<"block/current">> => fixture(<<"2002972">>) },
        Headers
    ).

%% Sync from the gateway into a fresh store: `{Result, Global, Indexed}'.
sync_from(Files) ->
    sync_from(Files, [], #{}).
sync_from(Files, Ahead, Extra) ->
    {Handle, URL} = fixture_gateway(Files),
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-verified">>),
    ok = hb_store:start(Store),
    Opts = maps:merge(#{
        <<"store">> => [Store],
        <<"gateway">> => URL,
        <<"arweave-scheduler-from">> => 2002970,
        <<"arweave-scheduler-from-hash">> => maps:get(<<"indep-hash">>, fixture_block(2002970)),
        <<"arweave-scheduler-block-batch">> => 1,
        <<"arweave-scheduler-fetch-attempts">> => 1
    }, Extra),
    try
        Result =
            case do_sync(not_found, Ahead, Opts) of
                {ok, State, _NewAhead} when Ahead =:= [] -> {ok, State};
                Other -> Other
            end,
        {
            Result,
            dev_arweave_scheduler_cache:read_global(Opts),
            [
                H
            ||
                H <- [2002970, 2002971, 2002972],
                {ok, _} <- [dev_arweave_scheduler_cache:read_block(H, Opts)]
            ]
        }
    after
        hb_store:stop(Store),
        hb_mock_server:stop(Handle)
    end.

verified_sync_test_() ->
    {timeout, 120, fun verified_sync/0}.

verified_sync() ->
    Honest = honest_files(),
    Hash70 = maps:get(<<"indep-hash">>, fixture_block(2002970)),
    % The tip is 2002972, so with depth 2 only 2002970 is confirmed, and its
    % two descendants are verified but not indexed.
    ?assertMatch(
        {{ok, #{ <<"to">> := 2002970, <<"block-hash">> := Hash70 }},
            {ok, _}, [2002970]},
        sync_from(Honest)
    ),
    Refused = fun(Files) ->
        {Result, Global, Indexed} = sync_from(Files),
        ?assertMatch({error, _}, Result),
        ?assertNotMatch({ok, _}, Global),
        ?assertEqual([], Indexed)
    end,
    % Depth not met: a confirming block is missing.
    Refused(maps:remove(<<"block/height/2002972">>, Honest)),
    % A confirming block, rehashed, that does not extend the chain.
    Refused(Honest#{ <<"block/height/2002972">> =>
        rehashed_json(fixture(<<"2002972">>),
            #{ <<"previous_block">> => Hash70 }) }),
    % A block whose fields do not recompute its indep_hash.
    Refused(Honest#{ <<"block/height/2002971">> =>
        hb_json:encode((hb_json:decode(fixture(<<"2002971">>)))#{
            <<"timestamp">> => 1 }) }),
    % A transaction whose header is unavailable: tx_root cannot be checked.
    [Header | _] = fixture_headers(),
    Refused(maps:remove(<<"tx/", (maps:get(<<"id">>, Header))/binary>>, Honest)).

verified(Height) ->
    {ok, Block} = verified_block(fixture_block(Height), #{}),
    {Height, Block}.

%% The blocks that confirmed the last batch open the next one: they are not
%% fetched again, and they are checked again against the chain.
ahead_reuse_test_() ->
    {timeout, 120, fun ahead_reuse/0}.

ahead_reuse() ->
    Honest = honest_files(),
    Hash70 = maps:get(<<"indep-hash">>, fixture_block(2002970)),
    Ahead = [verified(2002971), verified(2002972)],
    WithoutDescendants =
        maps:without(
            [<<"block/height/2002971">>, <<"block/height/2002972">>],
            Honest
        ),
    % Verified blocks the gateway no longer serves are enough to confirm
    % 2002970, and they are handed on.
    ?assertMatch(
        {{ok, #{ <<"to">> := 2002970, <<"block-hash">> := Hash70 }, Ahead},
            {ok, _}, [2002970]},
        sync_from(WithoutDescendants, Ahead, #{})
    ),
    % Carried blocks that no longer extend the chain stop the sync.
    Orphan =
        ar_block:block_message(
            rehashed_json(fixture(<<"2002972">>),
                #{ <<"previous_block">> => Hash70 }),
            #{}
        ),
    {ok, VerifiedOrphan} = verified_block(Orphan, #{}),
    {Result, _, Indexed} =
        sync_from(
            WithoutDescendants,
            [verified(2002971), {2002972, VerifiedOrphan}],
            #{}
        ),
    ?assertMatch({error, _}, Result),
    ?assertEqual([], Indexed).

%% A call advances the index for its budget, then returns what is committed:
%% with depth 0 the second batch (2002971, whose headers this gateway lacks)
%% fails, so only a call whose budget ends after the first one succeeds.
sync_budget_test_() ->
    {timeout, 120, fun sync_budget/0}.

sync_budget() ->
    Depth0 = #{ <<"arweave-scheduler-confirmation-depth">> => 0 },
    ?assertMatch(
        {{ok, #{ <<"to">> := 2002970 }}, {ok, _}, [2002970]},
        sync_from(honest_files(),
            [], Depth0#{ <<"arweave-scheduler-sync-budget-ms">> => 0 })
    ),
    ?assertMatch(
        {{error, _}, {ok, #{ <<"to">> := 2002970 }}, [2002970]},
        sync_from(honest_files(), [], Depth0)
    ).

retry_wait_test() ->
    Opts = #{
        <<"arweave-scheduler-fetch-attempts">> => 10,
        <<"arweave-scheduler-fetch-retry-ms">> => 100
    },
    Refused = {error, #{ <<"status">> => 429, <<"retry-after">> => <<"30">> }},
    ?assertEqual(30000, retry_wait(Refused, 10, Opts)),
    ?assertEqual(100, retry_wait({error, #{ <<"status">> => 500 }}, 10, Opts)),
    ?assertEqual(400, retry_wait({error, timeout}, 8, Opts)),
    ?assertEqual(?MAX_BACKOFF_MS, retry_wait(incomplete, 1, Opts#{
        <<"arweave-scheduler-fetch-attempts">> => 100 })),
    ?assertEqual(100,
        fetch_retry_delay(#{ <<"arweave-scheduler-fetch-retry-ms">> => 100 })).

%% A gateway's `retry-after' reaches the retry through `~arweave@2.9'.
retry_after_honoured_test_() ->
    {timeout, 60, fun retry_after_honoured/0}.

retry_after_honoured() ->
    [Header | _] = fixture_headers(),
    TXID = maps:get(<<"id">>, Header),
    Calls = counters:new(1, []),
    {ok, URL, Handle} =
        hb_mock_server:start(
            [
                {"/[...]", gateway,
                    fun(_) ->
                        counters:add(Calls, 1, 1),
                        case counters:get(Calls, 1) of
                            1 -> {429, #{ <<"retry-after">> => <<"1">> }, <<>>};
                            _ -> {200, hb_json:encode(Header)}
                        end
                    end}
            ]
        ),
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-retry">>),
    ok = hb_store:start(Store),
    Opts = #{
        <<"store">> => [Store],
        <<"gateway">> => URL,
        <<"arweave-scheduler-fetch-attempts">> => 2,
        <<"arweave-scheduler-fetch-retry-ms">> => 0
    },
    try
        Start = erlang:monotonic_time(millisecond),
        ?assertMatch({ok, #tx{}}, fetch_header_remote(TXID, Opts)),
        ?assert(erlang:monotonic_time(millisecond) - Start >= 1000),
        ?assertEqual(2, counters:get(Calls, 1))
    after
        hb_store:stop(Store),
        hb_mock_server:stop(Handle)
    end.

%% A gateway that refuses with `retry-after' is skipped for the next gateway at
%% once, and is not asked again, by any fetch, until its refusal has passed.
gateway_fallback_test_() ->
    {timeout, 60, fun gateway_fallback/0}.

gateway_fallback() ->
    [Header, Second | _] = fixture_headers(),
    Counter =
        fun(Calls, Reply) ->
            fun(_) -> counters:add(Calls, 1, 1), Reply() end
        end,
    Busy = counters:new(1, []),
    Good = counters:new(1, []),
    {ok, BusyURL, BusyHandle} =
        hb_mock_server:start([{"/[...]", busy,
            Counter(Busy, fun() -> {429, #{ <<"retry-after">> => <<"60">> }, <<>>} end)}]),
    Headers = #{ maps:get(<<"id">>, H) => H || H <- [Header, Second] },
    {ok, GoodURL, GoodHandle} =
        hb_mock_server:start([{"/[...]", good,
            fun(Req) ->
                counters:add(Good, 1, 1),
                Path = maps:get(<<"path">>, Req, <<>>),
                [ID | _] = lists:reverse(binary:split(Path, <<"/">>, [global])),
                {200, hb_json:encode(maps:get(ID, Headers))}
            end}]),
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-fallback">>),
    ok = hb_store:start(Store),
    Opts = #{
        <<"store">> => [Store],
        <<"arweave-scheduler-gateways">> => [BusyURL, GoodURL],
        <<"arweave-scheduler-fetch-attempts">> => 1
    },
    try
        Start = erlang:monotonic_time(millisecond),
        ?assertMatch({ok, #tx{}}, fetch_header_remote(maps:get(<<"id">>, Header), Opts)),
        ?assertMatch({ok, #tx{}}, fetch_header_remote(maps:get(<<"id">>, Second), Opts)),
        ?assert(erlang:monotonic_time(millisecond) - Start < 30000),
        % Asked at most once: first only if the rotation put it first, and
        % never again once it refused (`hb_http_gate:soonest/2').
        ?assert(counters:get(Busy, 1) =< 1),
        ?assertEqual(2, counters:get(Good, 1))
    after
        hb_store:stop(Store),
        hb_mock_server:stop(BusyHandle),
        hb_mock_server:stop(GoodHandle)
    end.

gateways_test() ->
    ?assertEqual([<<"https://a">>],
        gateways(#{ <<"gateway">> => <<"https://a">> })),
    ?assertEqual([<<"https://b">>, <<"https://c">>],
        gateways(#{ <<"gateway">> => <<"https://a">>,
            <<"arweave-scheduler-gateways">> => [<<"https://b">>, "https://c"] })),
    ?assertMatch(#{ <<"node">> := _ }, gateway_route([<<"https://a">>])),
    ?assertMatch(#{ <<"nodes">> := [_, _], <<"parallel">> := false },
        gateway_route([<<"https://a">>, <<"https://b">>])).

%% Three honest gateways, each paced at 10 requests/s: one sync (3 blocks, 78
%% headers) reads from all three, at about their summed rate. Asked in written
%% order, the first gateway's pace (5 s of waiting is within the gate's
%% patience) took every request, so a fallback list read at one gateway's
%% rate: the 2026-11-29 catch-up read 6.6 headers/s against arweave.net's
%% 8/s gate with two more gateways listed and idle.
gateways_share_a_sync_test_() ->
    {timeout, 120, fun gateways_share_a_sync/0}.

gateways_share_a_sync() ->
    Files = honest_files(),
    Start = fun(Name) ->
        Calls = counters:new(1, []),
        {ok, URL, Handle} = hb_mock_server:start([{"/[...]", Name,
            fun(#{ <<"path">> := <<"/", Path/binary>> }) ->
                counters:add(Calls, 1, 1),
                case maps:find(Path, Files) of
                    {ok, Body} -> {200, Body};
                    error -> {404, <<>>}
                end
            end}]),
        {URL, Handle, Calls}
    end,
    Sync = fun(Gateways) ->
        hb_http_gate:reset(),
        Store = hb_test_utils:test_store(hb_store_volatile, <<"ar-sched-share">>),
        ok = hb_store:start(Store),
        Opts = #{
            <<"store">> => [Store],
            <<"arweave-scheduler-gateways">> => [U || {U, _, _} <- Gateways],
            <<"http-gate-rates">> =>
                maps:from_list([{hb_http_gate:host(U), 10} || {U, _, _} <- Gateways]),
            <<"arweave-scheduler-from">> => 2002970,
            <<"arweave-scheduler-from-hash">> =>
                maps:get(<<"indep-hash">>, fixture_block(2002970)),
            <<"arweave-scheduler-block-batch">> => 1,
            <<"arweave-scheduler-header-workers">> => 16,
            <<"arweave-scheduler-fetch-attempts">> => 3
        },
        try
            T0 = erlang:monotonic_time(millisecond),
            {ok, #{ <<"to">> := 2002970 }, _} = do_sync(not_found, [], Opts),
            erlang:monotonic_time(millisecond) - T0
        after hb_store:stop(Store)
        end
    end,
    Gateways = [Start(G) || G <- [g1, g2, g3]],
    try
        One = Sync([hd(Gateways)]),
        [counters:put(C, 1, 0) || {_, _, C} <- Gateways],
        Three = Sync(Gateways),
        Served = [counters:get(C, 1) || {_, _, C} <- Gateways],
        ?debugFmt("one gateway ~p ms, three ~p ms, served ~p", [One, Three, Served]),
        % 82 requests (current, 3 blocks, 78 headers): ~8 s at 10/s, ~3 s at 30/s.
        ?assert(One >= 7000),
        ?assert(Three < One div 2),
        ?assert(lists:all(fun(N) -> N >= 20 end, Served))
    after [hb_mock_server:stop(H) || {_, H, _} <- Gateways]
    end.
