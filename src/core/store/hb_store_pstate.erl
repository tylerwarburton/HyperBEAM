%%% @doc Where the rows of the process-state namespace (`pstate/<proc>/<kind>/
%%% <slot>', `lib_process_cache') live: one LMDB environment for the slots,
%%% and a second one beside it for the checkpoints written off the slot.
%%%
%%% A checkpoint is a process's whole state, tens of MB in ~4 KB chunks. In
%%% the environment every slot and every deliverer commits through, writing
%%% one made LMDB pull runs of its free list into memory and write them back
%%% on each commit: on paralith (2026-12-02, a 320 GiB file with 300 GiB of
%%% free pages in 697,710 free-list entries) `lmdb_commit' rose from 1-4 ms to
%%% 17-63 ms in every half minute with checkpoints being written, and each
%%% deliverer's forced commit queued behind it -- pushes waited 10-27 s at the
%%% 95th percentile. In an environment of their own the checkpoints hold
%%% their own writer: nothing a slot or a deliverer commits waits for them,
%%% and their churn never fragments the slots' free list.
%%%
%%% Only the writer that works off the slot (`lib_process_cache:
%%% checkpoint_async/5') and a checkpoint restored from the cold tier write
%%% there. A row a slot writes as its own state -- every slot of a full-state
%%% process, the first slot of a delta process -- stays in the main
%%% environment, in the same commits as the slot's outbox, which delivery's
%%% exactly-once rule depends on. So an `f' (state) or `s' (marker) row may be
%%% in either environment, and every reader of those two kinds looks in both:
%%% the checkpoint environment first. A row's chunks are always in the
%%% environment its head is in. Rows written before this split are in the
%%% main environment and are read there until retention deletes them.
%%%
%%% Deletes take the main environment first, then the checkpoint one: a crash
%%% between them leaves an extra checkpoint, never a delta without its base.
%%%
%%% The checkpoint environment is `process-checkpoint-store': a store map,
%%% `false' for none (everything in the main environment, as before), or by
%%% default the main environment's own options under its name plus
%%% `-checkpoints'. It is resolved with the node's options where the main
%%% store is chosen (`lib_process_cache:blob_store/1',
%%% `hb_store_retention:store/1') and remembered by the main store's name, so
%%% a reader holding only the main store finds it.
-module(hb_store_pstate).
-export([resolve/2, checkpoints/1, writer/1, stores_for/2]).
-export([read/3, read_exact/2, list/2, list_page/5, delete/3]).
-export([split_keys/1]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(KEY(Main), {?MODULE, maps:get(<<"name">>, Main, undefined)}).

%% @doc Resolve and remember the checkpoint environment of `Main' from the
%% node's options. Returns `Main'.
resolve(none, _Opts) -> none;
resolve(Main, Opts) when is_map(Main) ->
    Ckpt =
        case hb_opts:get(<<"process-checkpoint-store">>, default, Opts) of
            default -> derived(Main);
            Store when is_map(Store) -> hb_store:normalize_store(Store);
            _ -> none
        end,
    case persistent_term:get(?KEY(Main), unset) of
        Ckpt -> ok;
        _ -> persistent_term:put(?KEY(Main), Ckpt)
    end,
    Main.

derived(Main = #{ <<"name">> := Name, <<"store-module">> := hb_store_lmdb }) ->
    maps:without([<<"access">>, <<"read-only">>],
        Main#{ <<"name">> => <<(hb_util:bin(Name))/binary, "-checkpoints">> });
derived(_) -> none.

%% @doc The checkpoint environment of `Main', or `none'.
checkpoints(Main) when is_map(Main) -> persistent_term:get(?KEY(Main), none);
checkpoints(_) -> none.

%% @doc Where a checkpoint written off the slot goes.
writer(Main) ->
    case checkpoints(Main) of
        none -> Main;
        Ckpt -> Ckpt
    end.

%% @doc The environments a key or listing path may be in, in read order.
stores_for(Main, Path) ->
    case checkpoints(Main) of
        none -> [Main];
        Ckpt ->
            case kind(Path) of
                checkpoint -> [Ckpt, Main];
                above -> [Main, Ckpt];
                slot -> [Main]
            end
    end.

%% `pstate/<proc>/<kind>[/...]': `f' and `s' rows are checkpoints; a path above
%% a kind (`pstate', `pstate/<proc>') spans both environments.
kind(Path) ->
    case binary:split(hb_util:bin(Path), <<"/">>, [global]) of
        [<<"pstate">>] -> above;
        [<<"pstate">>, _] -> above;
        [<<"pstate">>, _, K | _] when K == <<"f">>; K == <<"s">> -> checkpoint;
        _ -> slot
    end.

%% @doc Read a key, `Req' being an `hb_store:read' request without its
%% `read', from the first environment that has it: `{ok, Value, Store}' or
%% `not_found'.
read(Main, Key, Req) ->
    read_in(stores_for(Main, Key), Key, Req).

read_in([], _Key, _Req) -> not_found;
read_in([Store | Rest], Key, Req) ->
    case hb_store:read([Store], Req#{ <<"read">> => Key }, #{}) of
        {ok, Value} -> {ok, Value, Store};
        _ -> read_in(Rest, Key, Req)
    end.

%% @doc An exact read of a key: `{ok, Value}' or `{error, not_found}'.
read_exact(Main, Key) ->
    case read(Main, Key, #{ <<"exact">> => true }) of
        {ok, Value, _Store} -> {ok, Value};
        not_found -> {error, not_found}
    end.

%% @doc The children of a path in every environment it may be in.
list(Main, Path) ->
    case lists:usort(lists:append(
            [ L || S <- stores_for(Main, Path), {ok, L} <- [hb_store:list([S], Path, #{})] ])) of
        [] -> not_found;
        Names -> {ok, Names}
    end.

%% @doc One page of a listing (`hb_store:list' with `from', `limit' and
%% `direction'), merged across the environments: each answers its own first
%% `Limit' from `From', and the first `Limit' of the union are every one a
%% single environment holding all of them would have answered.
list_page(Main, Path, From, Direction, Limit) ->
    Req0 = #{ <<"list">> => Path, <<"limit">> => Limit, <<"direction">> => Direction },
    Req = case From of none -> Req0; _ -> Req0#{ <<"from">> => From } end,
    Names = lists:usort(lists:append(
        [ L || S <- stores_for(Main, Path), {ok, L} <- [hb_store:list([S], Req, #{})] ])),
    Ordered = case Direction of desc -> lists:reverse(Names); _ -> Names end,
    lists:sublist(Ordered, Limit).

%% @doc Delete `Keys' with `Fun(DB, Keys)' from each environment they may be
%% in: the main one first, then the checkpoint one. Returns the results of
%% `Fun', main first.
delete(Main, Keys, Fun) ->
    #{ <<"db">> := DB } = hb_store:find(Main),
    First = Fun(DB, Keys),
    case {checkpoints(Main), split_keys(Keys)} of
        {none, _} -> [First];
        {_, {_, []}} -> [First];
        {Ckpt, {_, CkptKeys}} ->
            #{ <<"db">> := CDB } = hb_store:find(Ckpt),
            [First, Fun(CDB, CkptKeys)]
    end.

%% @doc `{SlotKeys, CheckpointKeys}': the keys of `f' and `s' rows (and their
%% chunks) apart from the rest.
split_keys(Keys) ->
    lists:partition(fun(K) -> kind(K) =/= checkpoint end, Keys).

%%% Tests

kind_test() ->
    ?assertEqual(above, kind(<<"pstate">>)),
    ?assertEqual(above, kind(<<"pstate/P">>)),
    ?assertEqual(checkpoint, kind(<<"pstate/P/f">>)),
    ?assertEqual(checkpoint, kind(<<"pstate/P/f/000000000010.3">>)),
    ?assertEqual(checkpoint, kind(<<"pstate/P/s/000000000010">>)),
    ?assertEqual(slot, kind(<<"pstate/P/d/000000000010">>)),
    ?assertEqual(slot, kind(<<"pstate/P/x/000000000010">>)),
    ?assertEqual(slot, kind(<<"pstate/P/p">>)),
    ?assertEqual(slot, kind(<<"other/key">>)).

%% @doc A slot's or deliverer's forced commit on a fragmented main
%% environment stays as fast while a large checkpoint is being written as
%% when nothing is: the checkpoint's chunks wait in their own environment, so
%% the main one's commit carries none of them. Written into the main
%% environment instead, as before this split, every forced commit there
%% carried the chunks queued since the last one (paralith, 2026-12-02:
%% `lmdb_commit' 1-4 -> 17-63 ms). Both are measured and printed; the split
%% is held to within 3x (+5 ms) of the idle commit at the 95th percentile.
checkpoint_writes_never_hold_slot_commits_test_() ->
    {timeout, 600, fun() ->
        Base = <<"cache-TEST/pstate-commit-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
        Main = #{ <<"store-module">> => hb_store_lmdb, <<"name">> => Base,
                  <<"capacity">> => 8 * 1024 * 1024 * 1024, <<"sync">> => false,
                  <<"flush-every">> => 0 },
        Main = resolve(Main, #{}),
        % The checkpoint environment commits on its own flusher, as on a node.
        Ckpt = (checkpoints(Main))#{ <<"flush-every">> => 500 },
        ok = hb_store:start([Main], #{}, #{}),
        ok = hb_store:start([Ckpt], #{}, #{}),
        % Fragment the main environment: 4 KB chunks, every other one deleted.
        Chunk = crypto:strong_rand_bytes(4000),
        Frag = [ <<"pstate/F/f/", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 40000) ],
        lists:foreach(
            fun(Group) ->
                ok = hb_store:write([Main], maps:from_list([ {K, Chunk} || K <- Group ]), #{}),
                ok = hb_store:flush([Main], #{})
            end,
            groups(Frag, 500)),
        #{ <<"db">> := DB } = hb_store:find(Main),
        {ok, _} = elmdb:delete_batch(DB, [ K || {I, K} <- lists:enumerate(Frag), I rem 2 == 0 ]),
        ok = hb_store:flush([Main], #{}),
        Commit =
            fun(N) ->
                T0 = erlang:monotonic_time(microsecond),
                ok = hb_store:write([Main], #{ <<"pstate/S/x/", (integer_to_binary(N))/binary>> => <<"r">> }, #{}),
                ok = hb_store:flush([Main], #{}),
                erlang:monotonic_time(microsecond) - T0
            end,
        Measure =
            fun(Into) ->
                Stop = atomics:new(1, []),
                Writer =
                    case Into of
                        none -> undefined;
                        _ ->
                            spawn_link(fun() -> write_checkpoints(Into, Chunk, Stop, 0) end)
                    end,
                timer:sleep(200),
                Samples = [ begin timer:sleep(5), Commit(N) end || N <- lists:seq(1, 400) ],
                atomics:put(Stop, 1, 1),
                Writer =/= undefined andalso hb_store:flush([Into], #{}),
                percentile(Samples, 95) / 1000
            end,
        Idle = Measure(none),
        Shared = Measure(Main),
        Split = Measure(Ckpt),
        io:format(standard_error,
            "~nforced commit p95 on a fragmented main env: idle ~.2f ms, "
            "checkpoint into main ~.2f ms, checkpoint into its own env ~.2f ms~n",
            [Idle, Shared, Split]),
        ?assert(Split =< max(3 * Idle, Idle + 5))
    end}.

%% A checkpoint writer as `lib_process_cache:blob_put/4' is: at low priority,
%% 4 KB chunks, 64 to a write and a 1 ms pause after each, every write left
%% to the environment's commits; 20 MB a checkpoint, the last four kept.
write_checkpoints(Into, Chunk, Stop, Round) ->
    process_flag(priority, low),
    case atomics:get(Stop, 1) of
        1 -> ok;
        _ ->
            Keys = [ <<"pstate/C/f/", (integer_to_binary(Round rem 4))/binary, ".", (integer_to_binary(N))/binary>>
                   || N <- lists:seq(1, 5000) ],
            lists:foreach(
                fun(Group) ->
                    atomics:get(Stop, 1) == 0 andalso
                        begin
                            hb_store:write([Into], maps:from_list([ {K, Chunk} || K <- Group ]), #{}),
                            timer:sleep(1)
                        end
                end,
                groups(Keys, 64)),
            write_checkpoints(Into, Chunk, Stop, Round + 1)
    end.

groups([], _N) -> [];
groups(L, N) when length(L) =< N -> [L];
groups(L, N) -> {G, Rest} = lists:split(N, L), [G | groups(Rest, N)].

percentile(Samples, P) ->
    Sorted = lists:sort(Samples),
    lists:nth(max(1, min(length(Sorted), round(P / 100 * length(Sorted)))), Sorted).

resolve_test() ->
    Main = #{ <<"store-module">> => hb_store_lmdb, <<"name">> => <<"cache-TEST/pstate-resolve">>,
              <<"capacity">> => 1024 },
    Main = resolve(Main, #{}),
    ?assertMatch(#{ <<"name">> := <<"cache-TEST/pstate-resolve-checkpoints">>, <<"capacity">> := 1024 },
        checkpoints(Main)),
    ?assertEqual([checkpoints(Main), Main], stores_for(Main, <<"pstate/P/f/000000000001">>)),
    ?assertEqual([Main], stores_for(Main, <<"pstate/P/d/000000000001">>)),
    resolve(Main, #{ <<"process-checkpoint-store">> => false }),
    ?assertEqual(none, checkpoints(Main)),
    ?assertEqual([Main], stores_for(Main, <<"pstate/P/f/000000000001">>)),
    ?assertEqual(Main, writer(Main)).
