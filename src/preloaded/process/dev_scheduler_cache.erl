%%% @doc A module that provides a cache for scheduler assignments and locations.
-module(dev_scheduler_cache).
-export([write/3, write_spawn/2, read/3, flush/1, flush_async/1, flush_async/3,
         batch/2, hold/2]).
-export([list/2, latest/2]).
-export([signature_ids/2, write_message_slot/4, find_assigned/4]).
-export([set_durable/2, clear_durable/1, durable/1, read_durable/3]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%%% The pseudo-path prefix which the scheduler cache should use.
-define(SCHEDULER_CACHE_PREFIX, <<"~scheduler@1.0">>).

%% @doc Merge the scheduler store with the main store. Used before writing
%% to the cache.
opts(Opts) ->
    Opts#{
        <<"store">> =>
            case hb_opts:get(scheduler_store, undefined, Opts) of
                undefined -> unrouted_store(Opts);
                Store -> Store
            end
    }.

%% @doc The node's store, for a node with no scheduler store. An
%% `irreplaceable-store' becomes the scheduler's store when the node starts
%% (`node-services@1.0', the `start' hook). Configured but never started,
%% every assignment would land in the node's store, where retention may prune
%% it: refuse instead.
unrouted_store(Opts) ->
    case hb_opts:get(<<"irreplaceable-store">>, undefined, Opts) of
        undefined -> hb_opts:get(store, no_viable_store, Opts);
        _ -> throw({irreplaceable_store_not_started, <<"node-services@1.0">>})
    end.

%% @doc Cache an assignment under the process whose schedule was requested.
%% The assignment's own process field cannot select the cache namespace.
%% The assignment and its message are written packed, one row each
%% (`hb_cache', `cache-pack'), unless `scheduler-pack-messages' is false.
write(ProcID, RawAssignment, RawOpts) ->
    Assignment = hb_cache:ensure_all_loaded(RawAssignment, RawOpts),
    Opts = opts(RawOpts),
    % Write the message into the main cache
    Slot = hb_ao:get(<<"slot">>, Assignment, Opts),
    ?event(
        {writing_assignment,
            {proc_id, ProcID},
            {slot, Slot},
            {assignment, Assignment}
        }
    ),
    Pack = hb_opts:get(<<"scheduler-pack-messages">>, true, Opts) =/= false,
    case hb_cache:write(Assignment, Opts#{ <<"cache-pack">> => Pack }) of
        {ok, _UnsignedID} ->
            % Link the slot on the process to the signed message.
            ok = hb_cache:link(
                hb_message:id(Assignment, signed, Opts),
                hb_path:to_binary([
                    ?SCHEDULER_CACHE_PREFIX,
                    <<"assignments">>,
                    hb_util:human_id(ProcID),
                    hb_ao:normalize_key(Slot)
                ]),
                Opts
            ),
            ok;
        {error, Reason} ->
            ?event(error, {failed_to_write_assignment, {reason, Reason}}),
            {error, Reason}
    end.

%% @doc Run `Fun' with its writes to the scheduler store held and made as one
%% (`hb_store:batch/3'): a journaled store takes them in one writer call. A
%% held write cannot be read back inside `Fun'. A refused batch raises.
batch(Fun, RawOpts) ->
    Opts = opts(RawOpts),
    hb_store:batch(hb_opts:get(store, no_viable_store, Opts), Fun, Opts).

%% @doc `batch/2' without making the writes: `{Result, Commit}', where
%% `Commit()' makes them, from any process (`hb_store:hold/3').
hold(Fun, RawOpts) ->
    Opts = opts(RawOpts),
    hb_store:hold(hb_opts:get(store, no_viable_store, Opts), Fun, Opts).

%% @doc Commit the writes that the scheduler store holds in memory, such that
%% they survive a halt of the node.
flush(RawOpts) ->
    Opts = opts(RawOpts),
    hb_store:flush(hb_opts:get(store, no_viable_store, Opts), Opts).

%% @doc Flush without waiting: the caller is sent `{flushed, Ref, Result}',
%% `Result' being `ok' or `{error, Reason}'. Flushes asked for by many
%% callers at once share the store's commits (see `hb_store_offsite_journal').
flush_async(Opts) ->
    Ref = make_ref(),
    _ = flush_async(self(), Ref, Opts),
    Ref.

%% @doc Flush in the background, then send `{flushed, Ref, Result}' to
%% `Caller'.
flush_async(Caller, Ref, Opts) ->
    spawn(
        fun() ->
            Result =
                try flush(Opts) of
                    ok -> ok;
                    Other -> {error, Other}
                catch Class:Reason -> {error, {Class, Reason}}
                end,
            Caller ! {flushed, Ref, Result}
        end
    ),
    Ref.

%% @doc Write the initial assignment message to the cache.
write_spawn(RawInitMessage, Opts) ->
    InitMessage = hb_cache:ensure_all_loaded(RawInitMessage, Opts),
    case hb_cache:write(InitMessage, opts(Opts)) of
        {ok, _} = Res ->
            ok = write_referenced(InitMessage, Opts),
            Res;
        Error -> Error
    end.

%% @doc A definition that names its code by ID (a WASM `image', an aos
%% `module') cannot be recomputed without it: copy that message into the
%% scheduler's store too. A reference the node cannot read (a remote module
%% not cached here) is logged; the spawn goes on.
write_referenced(InitMessage, Opts) ->
    lists:foreach(
        fun(Key) ->
            case hb_maps:get(Key, InitMessage, undefined, Opts) of
                ID when ?IS_ID(ID) ->
                    case hb_cache:read(ID, Opts) of
                        {ok, Msg} ->
                            {ok, _} =
                                hb_cache:write(hb_cache:ensure_all_loaded(Msg, Opts), opts(Opts));
                        Other ->
                            ?event(warning,
                                {spawn_reference_not_kept, {key, Key}, {id, ID}, {read, Other}})
                    end;
                _ -> ok
            end
        end,
        [<<"image">>, <<"module">>]
    ).

%% @doc Get an assignment message from the cache.
read(ProcID, Slot, Opts) when is_integer(Slot) ->
    read(ProcID, hb_util:bin(Slot), Opts);
read(ProcID, Slot, RawOpts) ->
    Opts = opts(RawOpts),
    Store = hb_opts:get(store, no_viable_store, Opts),
    P1 = hb_path:to_binary([
        ?SCHEDULER_CACHE_PREFIX,
        <<"assignments">>,
        hb_util:human_id(ProcID),
        Slot
    ]),
    ?event(
        {read_assignment,
            {proc_id, ProcID},
            {slot, Slot},
            {store, Store}
        }
    ),
    % A slot this node no longer holds is read from the cold tier: its own
    % folder on the share, the other nodes' (verified), then Arweave
    % (`hb_store_cold'). It is verified against the process's definition,
    % which is in the node's stores: a foreign process's never is in the
    % scheduler's, and every slot of it was refused (`[scheduler]').
    Found =
        case hb_cache:read(P1, Opts) of
            {error, not_found} ->
                case hb_store_cold:read_assignment(ProcID, hb_util:int(Slot), RawOpts) of
                    {ok, Cold} -> {ok, Cold};
                    not_found -> {error, not_found}
                end;
            Local -> Local
        end,
    case Found of
        {ok, RawAssignment} ->
            % The scheduler relies on each assignment carrying its unsigned
            % commitment ID, which `hb_cache:read' does not add.
            Assignment =
                hb_message:normalize_commitments(RawAssignment, Opts),
            % If the slot key is not present, the format of the assignment is
            % AOS2, so we need to convert it to the canonical format.
            case hb_ao:get(<<"variant">>, Assignment, Opts) of
                <<"ao.TN.1">> ->
                    Loaded = hb_cache:ensure_all_loaded(Assignment, Opts),
                    Norm =
                        lib_scheduler_formats:aos2_to_assignment(Loaded, Opts),
                    ?event({normalized_aos2_assignment, Norm}),
                    {ok, Norm};
                <<"ao.N.1">> ->
                    {ok, hb_cache:ensure_all_loaded(Assignment, Opts)}
            end;
        {error, not_found} ->
            ?event(debug_sched, {read_assignment, {res, not_found}}),
            not_found
    end.

%% @doc Get the assignments for a process. If the store fails, raise the failure
%% to the caller: an empty list gives the next assignment slot 0.
list(ProcID, RawOpts) ->
    Opts = opts(RawOpts),
    hb_cache:list_numbered(
        hb_path:to_binary([
            ?SCHEDULER_CACHE_PREFIX,
            <<"assignments">>,
            hb_util:human_id(ProcID)
        ]),
        Opts#{ <<"store-failure">> => throw }
    ).

%% @doc The IDs of a message's signature commitments: those with a committer.
%% Each is derived from its signature and checked against it when the message
%% verifies (`sha256' of the signature for both `ans104@1.0' and `httpsig@1.0'),
%% so the same signature has the same ID in either encoding, and a signature
%% cannot be relabelled. A message signed twice has two, and neither may be
%% assigned again, so adding a signature to a message does not make it new.
signature_ids(Msg, Opts) ->
    Commitments = hb_cache:ensure_all_loaded(
        hb_maps:get(<<"commitments">>, Msg, #{}, Opts), Opts),
    lists:sort(
        [ hb_util:human_id(ID)
        || {ID, Comm} <- maps:to_list(Commitments),
           is_map(Comm), is_map_key(<<"committer">>, Comm) ]).

%% @doc Index the slot under each of the message's signature IDs, in the
%% scheduler's store, and the IDs under the slot (`slot-ids', what the cold
%% tier moves into `hb_store_dedupe' when it deletes the slot locally: the
%% IDs exactly as written, never derived again). The scheduler writes the
%% rows right after the assignment, and the store's commits keep write order,
%% so what is on disk after a crash is a prefix: an assignment without its
%% rows can only be one of the last written.
write_message_slot(_ProcID, [], _Slot, _RawOpts) -> ok;
write_message_slot(ProcID, IDs, Slot, RawOpts) ->
    Opts = opts(RawOpts),
    ok = hb_store:write(
        hb_opts:get(store, no_viable_store, Opts),
        maps:from_list(
            [ {slot_ids_path(ProcID, Slot), term_to_binary(lists:usort(IDs))} |
              [ {message_slot_path(ProcID, ID), hb_util:bin(Slot)} || ID <- IDs ] ]),
        Opts#{ <<"store-failure">> => throw }).

slot_ids_path(ProcID, Slot) ->
    hb_path:to_binary([
        ?SCHEDULER_CACHE_PREFIX,
        <<"slot-ids">>,
        hb_util:human_id(ProcID),
        hb_util:bin(Slot)
    ]).

%% @doc The slot at or below `Current' that already carries one of the
%% signature IDs: `{ok, Slot, ID}', or `not_found'; or `{unavailable, Why}'
%% when the IDs may belong to a slot the cold tier moved off local disk and
%% its copy cannot be read (`hb_store_cold:seen/4'): the message must wait,
%% never be assigned twice. A row is read by its exact
%% key (one `get', which sees the writes not yet flushed too; never a prefix
%% scan, which commits pending writes first). A row is trusted only if that
%% slot's assignment carries the ID, so a row whose assignment never landed
%% (or a slot reused after a failed flush) refuses nothing.
find_assigned(ProcID, IDs, Current, RawOpts) ->
    Opts = opts(RawOpts),
    Store = hb_opts:get(store, no_viable_store, Opts),
    find_assigned(ProcID, IDs, Current, Store, Opts#{ <<"store-failure">> => throw }).
find_assigned(ProcID, IDs, Current, Store, Opts) ->
    case find_local(ProcID, IDs, Current, Store, Opts) of
        not_found -> hb_store_cold:seen(Store, hb_util:human_id(ProcID), IDs, Opts);
        Found -> Found
    end.

find_local(_ProcID, [], _Current, _Store, _Opts) -> not_found;
find_local(ProcID, [ID | IDs], Current, Store, Opts) ->
    Req = #{ <<"read">> => message_slot_path(ProcID, ID), <<"exact">> => true },
    case hb_store:read(Store, Req, Opts) of
        {ok, SlotBin} ->
            Slot = hb_util:int(SlotBin),
            Carries =
                Slot =< Current andalso
                    case read(ProcID, Slot, Opts) of
                        {ok, Assignment} ->
                            lists:member(ID,
                                signature_ids(
                                    hb_maps:get(<<"body">>, Assignment, #{}, Opts),
                                    Opts)
                                ++ dev_scheduler_admission:ids(Assignment, Opts));
                        not_found -> false
                    end,
            case Carries of
                true -> {ok, Slot, ID};
                false -> find_local(ProcID, IDs, Current, Store, Opts)
            end;
        _ -> find_local(ProcID, IDs, Current, Store, Opts)
    end.

message_slot_path(ProcID, ID) ->
    hb_path:to_binary([
        ?SCHEDULER_CACHE_PREFIX,
        <<"message-slots">>,
        hb_util:human_id(ProcID),
        ID
    ]).

%% @doc The newest slot of a process scheduled here that is known durable
%% (flushed to the scheduler's store), as the process's scheduling server
%% last set it; `infinity' if none has (the process is not scheduled here).
%% An assignment above it may be written but not yet flushed: a crash can
%% lose it and the slot number be given to another message, so nothing may
%% be computed from it, pushed or served before it is durable.
durable(ProcID) ->
    case ets:lookup(durable_table(), hb_util:human_id(ProcID)) of
        [{_, Slot}] -> Slot;
        [] -> infinity
    end.

set_durable(ProcID, Slot) ->
    true = ets:insert(durable_table(), {hb_util:human_id(ProcID), Slot}),
    ok.

clear_durable(ProcID) ->
    true = ets:delete(durable_table(), hb_util:human_id(ProcID)),
    ok.

%% @doc Read an assignment only if its slot is durable: what compute and the
%% schedule served to others read.
read_durable(ProcID, Slot, Opts) ->
    case hb_util:int(Slot) =< durable(ProcID) of
        true -> read(ProcID, Slot, Opts);
        false -> not_found
    end.

%% @doc The node-wide table of durable slots. Its owner is a process of its
%% own that never exits, so the table outlives any scheduler or caller.
durable_table() ->
    case ets:whereis(dev_scheduler_durable) of
        undefined ->
            Self = self(),
            spawn(
                fun() ->
                    try ets:new(dev_scheduler_durable,
                            [named_table, public, {read_concurrency, true}]) of
                        _ ->
                            Self ! durable_table,
                            receive never -> ok end
                    catch error:badarg -> Self ! durable_table
                    end
                end
            ),
            receive durable_table -> ok end,
            ets:whereis(dev_scheduler_durable);
        Tab -> Tab
    end.

%% @doc Get the latest assignment from the cache.
latest(ProcID, RawOpts) ->
    Opts = opts(RawOpts),
    ?event({getting_assignments_from_cache, {proc_id, ProcID}, {opts, Opts}}),
    case dev_scheduler_cache:list(ProcID, Opts) of
        [] ->
            ?event({no_assignments_in_cache, {proc_id, ProcID}}),
            not_found;
        Assignments ->
            AssignmentNum = lists:max(Assignments),
            ?event(
                {found_assignment_from_cache,
                    {proc_id, ProcID},
                    {assignment_num, AssignmentNum}
                }
            ),
            {ok, Assignment} = dev_scheduler_cache:read(
                ProcID,
                AssignmentNum,
                Opts
            ),
            {AssignmentNum, Assignment}
    end.

%%% Tests

%% @doc Test that a volatile schedule is lost on restart.
volatile_schedule_test() ->
    VolStore = hb_test_utils:test_store(hb_store_fs, <<"volatile-sched">>),
    NonVolStore = hb_test_utils:test_store(hb_store_fs, <<"non-volatile-sched">>),
    Opts = #{
        <<"store">> => [NonVolStore],
        <<"scheduler-store">> => [VolStore]
    },
    hb_store:start(VolStore),
    hb_store:start(NonVolStore),
    Assignment = #{
        <<"variant">> => <<"ao.N.1">>,
        <<"process">> => ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
        <<"slot">> => 1,
        <<"hash-chain">> => <<"test-hash-chain">>
    },
    ?assertEqual(ok, write(ProcID, Assignment, Opts)),
    ?assertMatch({1, _}, latest(ProcID, Opts)),
    {ok, ReadAssignment} = read(ProcID, 1, Opts),
    ?assertEqual(ReadAssignment, hb_message:normalize_commitments(Assignment, Opts)),
    hb_store:stop(VolStore),
    hb_store:reset(VolStore),
    hb_store:start(VolStore),
    ?assertMatch(not_found, latest(ProcID, Opts)),
    ?assertMatch(not_found, read(ProcID, 1, Opts)).

%% @doc Test concurrent writes to scheduler store from multiple processes.
concurrent_scheduler_write_test() ->
    VolStore = hb_test_utils:test_store(hb_store_fs, <<"concurrent-vol">>),
    NonVolStore = hb_test_utils:test_store(hb_store_fs, <<"concurrent-nonvol">>),
    Opts = #{
        <<"store">> => [NonVolStore],
        <<"scheduler-store">> => [VolStore]
    },
    hb_store:start(VolStore),
    hb_store:start(NonVolStore),
    Workers = 50,
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Parent = self(),
    lists:foreach(fun(Slot) ->
        spawn_link(fun() ->
            Assignment = #{
                <<"process">> => ProcID,
                <<"slot">> => Slot,
                <<"hash-chain">> =>
                    <<"concurrent-test-", (integer_to_binary(Slot))/binary>>
            },
            Result = write(ProcID, Assignment, Opts),
            Parent ! {write_result, Slot, Result}
        end)
    end, lists:seq(1, Workers)),
    Results =
        lists:map(
            fun(Slot) ->
                receive
                    {write_result, Slot, Result} -> 
                        ?event(testing, {write_result, Slot, Result}),
                        Result
                after 5000 ->
                    timeout
                end
            end,
            lists:seq(1, Workers)
        ),
    ?event(testing, {concurrent_write_results, Results,Workers}),
    ?assertEqual(lists:duplicate(Workers, ok), Results),
    AllSlots = list(ProcID, Opts),
    ?event(testing, {all_slots, AllSlots}),
    ?assertEqual(Workers, length(AllSlots)),
    ?assertEqual(lists:seq(1, Workers), lists:sort(AllSlots)).

%% @doc Test concurrent reads during writes to detect race conditions.
concurrent_read_write_test() ->
    VolStore = hb_test_utils:test_store(hb_store_fs, <<"race-vol">>),
    NonVolStore = hb_test_utils:test_store(hb_store_fs, <<"race-nonvol">>),
    Opts = #{
        <<"store">> => [NonVolStore],
        <<"scheduler-store">> => [VolStore]
    },
    hb_store:start(VolStore),
    hb_store:start(NonVolStore),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Parent = self(),
    ?event(testing, {concurrent_test_proc_id, ProcID}),
    MkAssignment =
        fun(Slot) ->
            #{
                <<"variant">> => <<"ao.N.1">>,
                <<"process">> => ProcID,
                <<"slot">> => Slot,
                <<"hash-chain">> =>
                    <<"race-test-", (integer_to_binary(Slot))/binary>>
            }
        end,
    % Pre-write slot 1 synchronously so readers always have at least
    % one assignment available; otherwise under heavy CPU contention the
    % 10 reader processes can blast through their 100 reads before the
    % writer's first `write/3' lands, causing `TotalSuccessfulReads > 0'
    % to fail spuriously.
    write(ProcID, MkAssignment(1), Opts),
    spawn_link(fun() ->
        lists:foreach(fun(Slot) ->
            write(ProcID, MkAssignment(Slot), Opts),
            timer:sleep(1)
        end, lists:seq(2, 100)),
        ?event(testing, {writer_completed}),
        Parent ! writer_done
    end),
    lists:foreach(
        fun(ReaderNum) ->
            spawn_link(fun() ->
                ReadResults = lists:map(fun(Slot) ->
                    timer:sleep(rand:uniform(5)),
                    case read(ProcID, Slot, Opts) of
                        {ok, _} -> success;
                        not_found -> not_found
                    end
                end, lists:seq(1, 100)),
                SuccessCount = length([R || R <- ReadResults, R == success]),
                ?event(testing, {reader_done, ReaderNum, SuccessCount}),
                Parent ! {reader_done, ReaderNum, ReadResults}
            end)
        end,
        lists:seq(1, 10)
    ),
    receive 
        writer_done -> ok
    end,
    AllReaderResults = lists:map(fun(ReaderNum) ->
        receive
            {reader_done, ReaderNum, Results} -> Results
        end
    end, lists:seq(1, 10)),
    FinalSlots = list(ProcID, Opts),
    ?event(testing, {final_verification, {slots_found, length(FinalSlots)}}),
    ?assertEqual(100, length(FinalSlots)),
    ?assertEqual(lists:seq(1, 100), lists:sort(FinalSlots)),
    TotalSuccessfulReads = lists:sum([
        length([R || R <- Results, R == success]) || Results <- AllReaderResults
    ]),
    ?event(testing, {
        concurrent_read_stats,
        {total_successful_reads, TotalSuccessfulReads}
    }),
    ?assert(TotalSuccessfulReads > 0).

%% @doc Test writing a large volume of assignments to stress memory. Helps
%% identify memory leaks and also, checks performance issues.
large_assignment_volume_test_() ->
    {timeout, 30, fun large_assignment_volume/0}.
large_assignment_volume() ->
    VolStore = hb_test_utils:test_store(hb_store_fs, <<"volume-vol">>),
    NonVolStore = hb_test_utils:test_store(hb_store_fs, <<"volume-nonvol">>),
    Opts = #{
        <<"store">> => [NonVolStore],
        <<"scheduler-store">> => [VolStore]
    },
    hb_store:start(VolStore),
    hb_store:start(NonVolStore),
    VolumeSize = 500,
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    StartTime = erlang:monotonic_time(millisecond),
    lists:foreach(
        fun(Slot) ->
            Assignment = #{
                <<"variant">> => <<"ao.N.1">>,
                <<"process">> => ProcID,
                <<"slot">> => Slot,
                <<"hash-chain">> => crypto:strong_rand_bytes(64)
            },
            ?assertEqual(ok, write(ProcID, Assignment, Opts))
        end,
        lists:seq(1, VolumeSize)
    ),
    EndTime = erlang:monotonic_time(millisecond),
    ?event(testing, {large_volume_write_time, EndTime - StartTime}),
    AllSlots = list(ProcID, Opts),
    ?assertEqual(VolumeSize, length(AllSlots)),
    ?assertEqual(lists:seq(1, VolumeSize), lists:sort(AllSlots)),
    ReadStartTime = erlang:monotonic_time(millisecond),
    lists:foreach(fun(Slot) ->
        ?assertMatch({ok, _}, read(ProcID, Slot, Opts))
    end, lists:seq(1, VolumeSize)),
    ReadEndTime = erlang:monotonic_time(millisecond),
    ?event(testing, {large_volume_read_time, ReadEndTime - ReadStartTime}).

%% @doc Test rapid store restarts under load.
rapid_restart_test() ->
    VolStore = hb_test_utils:test_store(hb_store_fs, <<"restart-vol">>),
    NonVolStore = hb_test_utils:test_store(hb_store_fs, <<"restart-nonvol">>),
    Opts = #{
        <<"store">> => [NonVolStore],
        <<"scheduler-store">> => [VolStore]
    },
    hb_store:start(VolStore),
    hb_store:start(NonVolStore),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    lists:foreach(
        fun(Cycle) ->
            lists:foreach(
                fun(Slot) ->
                    Assignment = #{
                        <<"variant">> => <<"ao.N.1">>,
                        <<"process">> => ProcID,
                        <<"slot">> => Slot + (Cycle * 10),
                        <<"hash-chain">> =>
                            <<"restart-cycle-", (integer_to_binary(Cycle))/binary>>
                    },
                    ?assertEqual(ok, write(ProcID, Assignment, Opts))
                end,
                lists:seq(1, 10)
            ),
            SlotsBeforeRestart = list(ProcID, Opts),
            ?assertMatch([_|_], SlotsBeforeRestart),
            ?event(testing, {
                restart_cycle, Cycle, {slots_before, length(SlotsBeforeRestart)}
            }),
            hb_store:stop(VolStore),
            timer:sleep(10),
            hb_store:reset(VolStore),
            hb_store:start(VolStore),
            SlotsAfterRestart = list(ProcID, Opts),
            ?assertEqual([], SlotsAfterRestart),
            ?event({restart_verified, Cycle, {slots_after, length(SlotsAfterRestart)}})
        end,
        lists:seq(1, 5)
    ).

%% @doc Test scheduler store behavior during reset store operations.
mixed_store_reset_operations_test() ->
    VolStore = hb_test_utils:test_store(hb_store_fs, <<"mixed-vol">>),
    NonVolStore = hb_test_utils:test_store(hb_store_fs, <<"mixed-nonvol">>),
    Opts = #{
        <<"store">> => [NonVolStore],
        <<"scheduler-store">> => [VolStore]
    },
    hb_store:start(VolStore),
    hb_store:start(NonVolStore),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Assignment1 = #{
        <<"variant">> => <<"ao.N.1">>,
        <<"process">> => ProcID,
        <<"slot">> => 1,
        <<"hash-chain">> => <<"mixed-test-1">>
    },
    ?assertEqual(ok, write(ProcID, Assignment1, Opts)),
    ?event(testing, {assignment_written, ProcID}),
    hb_store:reset(NonVolStore),
    ReadAfterNonVolReset = read(ProcID, 1, Opts),
    ?assertMatch({ok, _}, ReadAfterNonVolReset),
    ?event(testing, {after_nonvol_reset, ReadAfterNonVolReset}),
    hb_store:reset(VolStore),
    ReadAfterVolReset = read(ProcID, 1, Opts),
    ?assertEqual(not_found, ReadAfterVolReset),
    ?event(testing, {after_vol_reset, ReadAfterVolReset}).

%% @doc Invalid process targets cannot select an assignment cache namespace.
invalid_assignment_stress_test() ->
    VolStore = hb_test_utils:test_store(hb_store_fs, <<"invalid-vol">>),
    NonVolStore = hb_test_utils:test_store(hb_store_fs, <<"invalid-nonvol">>),
    Opts = #{
        <<"store">> => [NonVolStore],
        <<"scheduler-store">> => [VolStore]
    },
    hb_store:start(VolStore),
    hb_store:start(NonVolStore),
    InvalidAssignments = [
        {not_found, #{}},
        {<<"invalid">>, #{}},
        {not_found, #{<<"slot">> => 1}},
        {<<>>, #{<<"slot">> => 1}},
        {<<"valid">>, #{<<"slot">> => -1}},
        {<<"valid">>, #{<<"slot">> => <<"not-integer">>}}
    ],
    ?event(testing, {testing_invalid_assignments, length(InvalidAssignments)}),
    Results = lists:map(fun({ProcID, Assignment}) ->
        Result = try
            write(ProcID, Assignment, Opts)
        catch
            _:_ -> error
        end,
        ?assertNotEqual(ok, Result),
        Result
    end, InvalidAssignments),
    
    ErrorCount = length([R || R <- Results, R == error]),
    ?event(
        {invalid_assignment_results,
            {errors, ErrorCount},
            {total, length(InvalidAssignments)}
        }
    ),
    ?assertEqual(6, ErrorCount).

%% @doc Test system behavior with corrupted data in volatile store.
volatile_store_corruption_test() ->
    VolStore = hb_test_utils:test_store(hb_store_fs, <<"corruption-vol">>),
    NonVolStore = hb_test_utils:test_store(hb_store_fs, <<"corruption-nonvol">>),
    Opts = #{
        <<"store">> => [NonVolStore],
        <<"scheduler-store">> => [VolStore]
    },
    hb_store:start(VolStore),
    hb_store:start(NonVolStore),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Assignment = #{
        <<"variant">> => <<"ao.N.1">>,
        <<"process">> => ProcID,
        <<"slot">> => 1,
        <<"hash-chain">> => <<"corruption-test">>
    },
    ?assertEqual(ok, write(ProcID, Assignment, Opts)),
    ReadBeforeCorruption = read(ProcID, 1, Opts),
    ?assertMatch({ok, _}, ReadBeforeCorruption),
    ?event(testing, {before_corruption, ReadBeforeCorruption}),
    hb_store:reset(VolStore),
    ?event(testing, {volatile_store_reset}),
    ReadAfterCorruption = read(ProcID, 1, Opts),
    SlotsAfterCorruption = list(ProcID, Opts),
    LatestAfterCorruption = latest(ProcID, Opts),
    ?assertEqual(not_found, ReadAfterCorruption),
    ?assertEqual([], SlotsAfterCorruption),
    ?assertEqual(not_found, LatestAfterCorruption),
    ?event(testing,
        { corruption_recovery_verified,
            { read, ReadAfterCorruption },
            { list, length(SlotsAfterCorruption) }, 
            { latest, LatestAfterCorruption }
    }).

%% @doc An assignment written by the scheduler cache lands in the
%% irreplaceable store with its whole message, readable from that store
%% alone, and reads back through the node's store list.
assignment_lands_in_irreplaceable_store_test() ->
    Main = hb_test_utils:test_store(hb_store_lmdb, <<"irr-main2">>),
    Irr = hb_test_utils:test_store(hb_store_lmdb, <<"irr-irr2">>),
    hb_store:start(Main),
    Node = hb_store_irreplaceable:node_message(#{ <<"store">> => [Main], <<"irreplaceable-store">> => Irr,
                           <<"priv-wallet">> => ar_wallet:new() }),
    Body = hb_message:commit(#{ <<"type">> => <<"Message">>,
                                <<"data">> => crypto:strong_rand_bytes(200) }, Node),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Assignment = hb_message:commit(#{ <<"variant">> => <<"ao.N.1">>, <<"process">> => ProcID,
                                      <<"slot">> => 0, <<"body">> => Body }, Node),
    ok = write(ProcID, Assignment, Node),
    ok = flush(Node),
    Path = <<"~scheduler@1.0/assignments/", ProcID/binary, "/0">>,
    ?assertMatch({ok, _}, hb_store:read([Irr], Path, #{})),
    ?assertMatch({error, _}, hb_store:read([Main], Path, #{})),
    % The irreplaceable store alone holds the whole assignment. (Signing may
    % also leave a copy of the body in the main store; that copy is derived.)
    IrrOnly = #{ <<"store">> => [Irr] },
    {ok, Read} = read(ProcID, 0, IrrOnly),
    Loaded = hb_cache:ensure_all_loaded(Read, IrrOnly),
    ?assertEqual(hb_message:id(Assignment, signed, Node),
                 hb_message:id(Loaded, signed, Node)),
    ?assert(hb_message:verify(Loaded, all, IrrOnly)),
    BodyID = hb_message:id(Body, signed, Node),
    % A message read by ID through the node's own store list finds it.
    ?assertMatch({ok, _}, hb_cache:read(BodyID, Node)).

%% @doc With an offsite journal, an assignment shipped and restored into an
%% empty store reads back whole from that store alone.
assignment_restores_from_offsite_journal_test() ->
    Main = hb_test_utils:test_store(hb_store_lmdb, <<"irr-main3">>),
    Irr = hb_test_utils:test_store(hb_store_lmdb, <<"irr-irr3">>),
    Target = <<(maps:get(<<"name">>, Irr))/binary, "-export">>,
    hb_store:start(Main),
    Node =
        hb_store_irreplaceable:node_message(#{
            <<"store">> => [Main],
            <<"irreplaceable-store">> => Irr,
            <<"irreplaceable-export">> => #{ <<"path">> => Target },
            <<"priv-wallet">> => ar_wallet:new()
        }),
    [Wrapped] = hb_opts:get(<<"scheduler-store">>, undefined, Node),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Assignments =
        [
            hb_message:commit(#{
                <<"variant">> => <<"ao.N.1">>,
                <<"process">> => ProcID,
                <<"slot">> => Slot,
                <<"body">> =>
                    hb_message:commit(#{
                        <<"type">> => <<"Message">>,
                        <<"data">> => crypto:strong_rand_bytes(300)
                    }, Node)
            }, Node)
        ||
            Slot <- [0, 1, 2]
        ],
    lists:foreach(
        fun(A) -> ok = write(ProcID, A, Node), ok = flush(Node) end,
        Assignments
    ),
    idle = hb_store_offsite_journal:ship_now(Wrapped),
    Fresh = hb_test_utils:test_store(hb_store_lmdb, <<"irr-fresh3">>),
    hb_store:start(Fresh),
    {ok, _} = hb_store_offsite_journal:restore(Target, Fresh),
    FreshOpts = #{ <<"store">> => [Fresh] },
    ?assertEqual([0, 1, 2], lists:sort(list(ProcID, FreshOpts))),
    lists:foreach(
        fun(A) ->
            Slot = hb_ao:get(<<"slot">>, A, Node),
            {ok, R} = read(ProcID, Slot, FreshOpts),
            ?assertEqual(hb_message:id(A, signed, Node), hb_message:id(R, signed, Node)),
            Loaded = hb_cache:ensure_all_loaded(R, FreshOpts),
            ?assertEqual(
                hb_ao:get(<<"body/data">>, A, Node),
                hb_ao:get(<<"body/data">>, Loaded, FreshOpts)
            ),
            ?assert(hb_message:verify(Loaded, all, FreshOpts))
        end,
        Assignments
    ).

%% @doc A definition whose code is named by ID carries that code into the
%% scheduler's store: readable from it alone.
spawn_carries_referenced_image_test() ->
    Main = hb_test_utils:test_store(hb_store_lmdb, <<"img-main">>),
    Irr = hb_test_utils:test_store(hb_store_lmdb, <<"img-irr">>),
    ok = hb_store:start([Main, Irr], #{}, #{}),
    Opts = #{ <<"store">> => [Main], <<"scheduler-store">> => [Irr],
              <<"priv-wallet">> => ar_wallet:new() },
    Image = hb_message:commit(#{ <<"data">> => crypto:strong_rand_bytes(500),
                                 <<"content-type">> => <<"application/wasm">> }, Opts),
    {ok, _} = hb_cache:write(Image, Opts),
    ImageID = hb_message:id(Image, signed, Opts),
    Proc = hb_message:commit(#{ <<"type">> => <<"Process">>, <<"image">> => ImageID,
                                <<"device">> => <<"process@1.0">> }, Opts),
    {ok, _} = write_spawn(Proc, Opts),
    {ok, Read} = hb_cache:read(ImageID, #{ <<"store">> => [Irr] }),
    ?assertEqual(hb_maps:get(<<"data">>, Image, Opts),
                 hb_maps:get(<<"data">>, hb_cache:ensure_all_loaded(Read, #{ <<"store">> => [Irr] }), Opts)).

%% @doc A foreign process's slot that this node no longer holds is read from a
%% peer's cold folder and verified against the process's definition, which is
%% in the node's stores and never in the scheduler's: every such slot was
%% refused (`[scheduler]'), RSA or Ed25519 scheduled alike.
cold_foreign_slot_verified_test_() ->
    {timeout, 120, fun() ->
        lists:foreach(fun(KeyType) ->
            Peer = #{ opts := POpts, p := P } = hb_store_cold:test_env("cache-peer", KeyType),
            hb_store_cold:assign(Peer, lists:seq(0, 19), 3600000),
            ok = hb_store_cold:tick(POpts),
            Me = #{ opts := MOpts0 } = hb_store_cold:test_env("cache-reader", ?RSA_KEY_TYPE),
            {ok, Proc} = hb_cache:read(P, POpts),
            {ok, _} = hb_cache:write(hb_cache:ensure_all_loaded(Proc, POpts),
                MOpts0#{ <<"store">> => [maps:get(main, Me)] }),
            Cold = maps:get(<<"cold-tier">>, MOpts0),
            MOpts = MOpts0#{ <<"cold-tier">> => Cold#{ <<"peers">> =>
                [#{ <<"node">> => <<"peer">>,
                    <<"path">> => list_to_binary(hb_store_cold:share(POpts)) }] } },
            {ok, A} = read(P, 2, MOpts),
            ?assertEqual(2, hb_util:int(hb_ao:get(<<"slot">>, A, MOpts)))
        end, [?RSA_KEY_TYPE, ?EDDSA_KEY_TYPE])
    end}.
