%%% @doc Where the rows of the process-state namespace (`pstate/<proc>/<kind>/
%%% <slot>', `lib_process_cache') live: one LMDB environment for the slots,
%%% and beside it, for the checkpoints written off the slot, one environment
%%% per hour that is dropped whole when nothing in it is needed.
%%%
%%% A checkpoint is a process's whole state, tens of MB in ~4 KB chunks. In
%%% the environment every slot and every deliverer commits through, writing
%%% one made LMDB pull runs of its free list into memory and write them back
%%% on each commit: on paralith (2026-12-02, a 320 GiB file with 300 GiB of
%%% free pages in 697,710 free-list entries) `lmdb_commit' rose from 1-4 ms to
%%% 17-63 ms in every half minute with checkpoints being written, and each
%%% deliverer's forced commit queued behind it -- pushes waited 10-27 s at the
%%% 95th percentile. Out of that environment the checkpoints hold their own
%%% writer, and nothing a slot or a deliverer commits waits for them.
%%%
%%% And no entry of a checkpoint is ever deleted. Deleting them is what left
%%% that free list: ~290 GB of checkpoints a day, written and deleted again.
%%% Each hour's checkpoints go to an environment of their own
%%% (`<main>-checkpoints.h/<hour start, unix seconds>'), and retention drops a
%%% whole hour -- closes it and removes its directory -- once it holds no
%%% process's last copy of a checkpoint retention keeps (`drop/2'). Before
%%% that, a kept checkpoint whose only copy is in that hour is copied into the
%%% current one. So the disk comes back the moment an
%%% hour goes, and no free list builds up anywhere: local disk holds a couple
%%% of hours of checkpoints, and their history is the cold tier's.
%%%
%%% Only the writer that works off the slot (`lib_process_cache:
%%% checkpoint_async/5') and a checkpoint restored from the cold tier write
%%% there. A row a slot writes as its own state -- every slot of a full-state
%%% process, the first slot of a delta process -- stays in the main
%%% environment, in the same commits as the slot's outbox, which delivery's
%%% exactly-once rule depends on. So an `f' (state) or `s' (marker) row may be
%%% in several environments, and every reader of those two kinds looks in all
%%% of them: the hours newest first, then the main environment. Hour order is
%%% not slot order (a restore puts an old slot in the current hour), so a
%%% listing is the union of all of them, and "the newest at or below a slot"
%%% is taken over the union. A row's chunks are always in the environment
%%% its head is in.
%%%
%%% Per-key deletes take the main environment first, then any single
%%% checkpoint environment (`process-checkpoint-store'); the hours take none.
%%%
%%% `process-checkpoint-store': `false' puts everything in the main
%%% environment, as before; a store map is one checkpoint environment, deleted
%%% from per key (the layout of the release before the hours, read and
%%% deleted from as such when its directory is there). Otherwise
%%% `process-checkpoint-bucket-seconds' (default 3600) is the width of an
%%% hour. It is all resolved with the node's options where the main store is
%%% chosen (`lib_process_cache:blob_store/1', `hb_store_retention:store/1')
%%% and remembered by the main store's name.
%%%
%%% An hour is not a store `hb_store' keeps: its environment is opened once,
%%% by `hb_store_lmdb:start/3' with no flusher, and the store map it is used
%%% by carries its handles, so `hb_store_lmdb' never looks it up. Both of
%%% `hb_store''s registry and the flusher's health map are `persistent_term'
%%% entries, and every put or erase of one is a node-wide garbage collection:
%%% an hour each way is too many on a node with heaps this large. The list
%%% of hours and their open handles are in an ETS table instead, and the
%%% checkpoint writer commits its hour itself.
-module(hb_store_pstate).
-export([resolve/2, checkpoints/1, writer/1, stores_for/2, bucketed/1, is_hour/1]).
-export([read/3, read_exact/2, list/2, list_page/5, delete/3]).
-export([split_keys/1, drop/2]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(KEY(Main), {?MODULE, maps:get(<<"name">>, Main, undefined)}).
-define(TABLE, hb_store_pstate_hours).
-define(OWNER, hb_store_pstate_owner).
%% Every hours root seen: a fresh owner lists their hours again. Put once per
%% root, when it is first resolved.
-define(ROOTS, {?MODULE, roots}).
-define(DEFAULT_WIDTH, 3600).
%% An hour leaves the list of hours, and is closed and removed at the first
%% drop at least this long after: a reader that took the list before it left
%% has long finished.
-define(CLOSE_AFTER_MS, 60000).
-define(COPY_GROUP, 64).

%%% Configuration

%% @doc Resolve and remember where `Main''s checkpoints go from the node's
%% options. Returns `Main'.
%% It runs on every slot's write, so it is only worked out (a directory
%% listed, one checked) when the options it reads change.
resolve(none, _Opts) -> none;
resolve(Main, Opts) when is_map(Main) ->
    Want = {hb_opts:get(<<"process-checkpoint-store">>, default, Opts), width(Opts)},
    case persistent_term:get(?KEY(Main), unset) of
        {Want, _Cfg} -> ok;
        _ ->
            Cfg =
                case Want of
                    {default, none} -> single(derived(Main, <<"-checkpoints">>));
                    {default, W} ->
                        #{ hours => #{ root => <<(name(Main))/binary, "-checkpoints.h">>,
                                       width => W, template => template(Main) },
                           single => existing(derived(Main, <<"-checkpoints">>)) };
                    {Store, _} when is_map(Store) -> single(hb_store:normalize_store(Store));
                    _ -> none
                end,
            persistent_term:put(?KEY(Main), {Want, Cfg}),
            case Cfg of
                #{ hours := #{ root := Root } } -> discover(name(Main), Root);
                _ -> ok
            end
    end,
    Main.

width(Opts) ->
    case hb_opts:get(<<"process-checkpoint-bucket-seconds">>, ?DEFAULT_WIDTH, Opts) of
        false -> none;
        <<"false">> -> none;
        N ->
            case hb_util:int(N) of
                W when W > 0 -> W;
                _ -> none
            end
    end.

single(none) -> none;
single(Store) -> #{ single => Store }.

derived(Main = #{ <<"store-module">> := hb_store_lmdb }, Suffix) ->
    (template(Main))#{ <<"name">> => <<(name(Main))/binary, Suffix/binary>> };
derived(_, _) -> none.

template(Main) -> maps:without([<<"access">>, <<"read-only">>], Main).

name(Store) -> hb_util:bin(maps:get(<<"name">>, Store)).

%% The single environment of the release before the hours, if this node has
%% one: read and deleted from, never written.
existing(none) -> none;
existing(Store) ->
    case hb_file:read_file_info(name(Store)) of
        {ok, _} -> Store;
        _ -> none
    end.

cfg(Main) when is_map(Main) ->
    case persistent_term:get(?KEY(Main), none) of
        {_Want, Cfg} -> Cfg;
        none -> none
    end;
cfg(_) -> none.

%% @doc Whether `Main''s checkpoints go to hours.
bucketed(Main) ->
    case cfg(Main) of
        #{ hours := _ } -> true;
        _ -> false
    end.

%% @doc Every checkpoint environment of `Main', in read order: the hours,
%% newest first, then a single checkpoint environment.
checkpoints(Main) ->
    case cfg(Main) of
        none -> [];
        Cfg ->
            [ H || is_map_key(hours, Cfg), Id <- hours(Main), H <- readable_hour(Cfg, Id) ] ++
                [ S || S <- [maps:get(single, Cfg, none)], S =/= none ]
    end.

%% The checkpoint environments deleted from per key.
per_key(Main) ->
    case cfg(Main) of
        none -> [];
        Cfg -> [ S || S <- [maps:get(single, Cfg, none)], S =/= none ]
    end.

%% @doc Where a checkpoint written off the slot, or restored, goes.
writer(Main) ->
    case cfg(Main) of
        none -> Main;
        #{ hours := #{ width := W } } = Cfg ->
            Id = current(W),
            ok = ensure_hour(name(Main), Id),
            open_hour(Cfg, Id);
        #{ single := Store } -> Store
    end.

%% An hour's store options (no handles: its name, for its directory).
hour(#{ hours := #{ root := Root, template := T } }, Id) ->
    (maps:without([<<"db">>, <<"env">>], T))#{
        <<"name">> => <<Root/binary, "/", (integer_to_binary(Id))/binary>>,
        <<"flush-every">> => 0 }.

%% An hour's store, with its handles: opened once, by the table's owner.
open_hour(Cfg, Id) ->
    Hour = hour(Cfg, Id),
    case ets:whereis(?TABLE) =/= undefined andalso ets:lookup(?TABLE, {open, name(Hour)}) of
        [{_, Open}] -> Open;
        _ ->
            case call({open, Hour}) of
                {error, Why} -> erlang:error({checkpoint_hour_unavailable, name(Hour), Why});
                Open -> Open
            end
    end.

%% @doc Whether `Store' is an open checkpoint hour: it has no flusher, so
%% its writer commits it, a group of chunks at a time (`lib_process_cache:
%% blob_put/4'). One commit of a whole checkpoint, tens of MB, slowed the
%% main environment's commits as much as writing it there did.
is_hour(Store = #{ <<"db">> := _, <<"name">> := Name }) when is_map(Store) ->
    binary:match(hb_util:bin(Name), <<"-checkpoints.h/">>) =/= nomatch;
is_hour(_) -> false.

%% For a reader: an hour that cannot be opened is passed over (said once per
%% read), not a failed read of every checkpoint.
readable_hour(Cfg, Id) ->
    try [open_hour(Cfg, Id)]
    catch error:{checkpoint_hour_unavailable, Name, Why} ->
        ?event(warning, {checkpoint_hour_unreadable, {hour, Name}, {reason, Why}}),
        []
    end.

current(W) -> (erlang:system_time(second) div W) * W.

%% @doc The environments a key or listing path may be in, in read order.
stores_for(Main, Path) ->
    case checkpoints(Main) of
        [] -> [Main];
        Ckpts ->
            case kind(Path) of
                checkpoint -> Ckpts ++ [Main];
                above -> [Main | Ckpts];
                slot -> [Main]
            end
    end.

%% `pstate/<proc>/<kind>[/...]': `f' and `s' rows are checkpoints; a path above
%% a kind (`pstate', `pstate/<proc>') spans every environment.
kind(Path) ->
    case binary:split(hb_util:bin(Path), <<"/">>, [global]) of
        [<<"pstate">>] -> above;
        [<<"pstate">>, _] -> above;
        [<<"pstate">>, _, K | _] when K == <<"f">>; K == <<"s">> -> checkpoint;
        _ -> slot
    end.

%%% The list of hours: an ETS table, written by its owner only.

hours(Main) ->
    case ets:whereis(?TABLE) of
        undefined -> [];
        _ ->
            case ets:lookup(?TABLE, {hours, name(Main)}) of
                [{_, Ids}] -> Ids;
                [] -> []
            end
    end.

discover(MainName, Root) ->
    Roots = persistent_term:get(?ROOTS, #{}),
    case maps:get(MainName, Roots, undefined) of
        Root -> ok;
        _ -> persistent_term:put(?ROOTS, Roots#{ MainName => Root })
    end,
    call({discover, MainName, on_disk(Root)}).

on_disk(Root) ->
    case hb_file:list_dir(Root) of
        {ok, Names} -> [ I || N <- Names, I <- [catch list_to_integer(N)], is_integer(I) ];
        _ -> []
    end.

ensure_hour(MainName, Id) ->
    case ets:whereis(?TABLE) =/= undefined andalso
            lists:member(Id, case ets:lookup(?TABLE, {hours, MainName}) of [{_, L}] -> L; [] -> [] end) of
        true -> ok;
        false -> call({add, MainName, Id})
    end.

call(Msg) ->
    Owner = owner(),
    Ref = erlang:monitor(process, Owner),
    Owner ! {Msg, self(), Ref},
    receive
        {Ref, Reply} -> erlang:demonitor(Ref, [flush]), Reply;
        {'DOWN', Ref, process, _, Reason} -> erlang:error({hb_store_pstate_owner_down, Reason})
    end.

%% The table's owner. A request that fails (an hour that cannot be opened:
%% a full disk or map) is answered `{error, Why}', never a crash: the table
%% dies with its owner. Should the owner die all the same, the next one
%% lists every known root's hours from disk again, so no hour is lost from
%% the list (where a reader would miss it and no drop would ever take it).
owner() ->
    case whereis(?OWNER) of
        undefined ->
            Self = self(),
            _ = spawn(fun() ->
                try register(?OWNER, self()) of
                    true ->
                        ?TABLE = ets:new(?TABLE, [named_table, public, set, {read_concurrency, true}]),
                        [ catch handle({discover, MainName, on_disk(Root)})
                        || {MainName, Root} <- maps:to_list(persistent_term:get(?ROOTS, #{})) ],
                        Self ! {?OWNER, ready},
                        owner_loop()
                catch error:badarg -> Self ! {?OWNER, ready}
                end
            end),
            receive {?OWNER, ready} -> ok after 5000 -> ok end,
            owner();
        Pid -> Pid
    end.

owner_loop() ->
    receive
        {Msg, From, Ref} when is_pid(From), is_reference(Ref) ->
            Reply =
                try handle(Msg)
                catch Class:Why:Stack ->
                    ?event(error, {hb_store_pstate_request_failed, {request, Msg},
                        {class, Class}, {reason, Why}, {stack, Stack}}),
                    {error, {Class, Why}}
                end,
            From ! {Ref, Reply};
        _ -> ok
    end,
    owner_loop().

known(MainName) ->
    case ets:lookup(?TABLE, {hours, MainName}) of [{_, L}] -> L; [] -> [] end.

handle({discover, MainName, Ids}) ->
    ets:insert(?TABLE, {{hours, MainName}, lists:reverse(lists:usort(known(MainName) ++ Ids))}),
    ok;
handle({add, MainName, Id}) ->
    ets:insert(?TABLE, {{hours, MainName}, lists:reverse(lists:usort([Id | known(MainName)]))}),
    ok;
handle({leave, MainName, Id}) ->
    ets:insert(?TABLE, {{hours, MainName}, lists:delete(Id, known(MainName))}),
    ets:insert(?TABLE, {{leaving, MainName, Id}, erlang:monotonic_time(millisecond)}),
    ok;
handle({left, MainName, Id}) ->
    ets:delete(?TABLE, {leaving, MainName, Id}),
    ok;
%% A fresh owner reopening an hour the last one opened is safe: `elmdb' keeps
%% one environment per path (its `ENVIRONMENTS' registry) and hands back the
%% one already open, so the handles a reader or writer still holds and the
%% new ones are the same environment, never a second open of it.
handle({open, Hour}) ->
    Name = name(Hour),
    case ets:lookup(?TABLE, {open, Name}) of
        [{_, O}] -> O;
        [] ->
            {ok, Instance} = hb_store_lmdb:start(Hour, #{}, #{}),
            O = maps:merge(Hour, Instance),
            ets:insert(?TABLE, {{open, Name}, O}),
            O
    end;
handle({close, Name}) ->
    case ets:lookup(?TABLE, {open, Name}) of
        [{_, O}] ->
            _ = hb_store_lmdb:stop(O, #{}, #{}),
            ets:delete(?TABLE, {open, Name});
        [] -> ok
    end,
    hb_store_lmdb:forget(Name),
    ok.

%%% Reads, listings, deletes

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

%% @doc Delete `Keys' with `Fun(DB, Keys)' from each environment they are
%% deleted from per key: the main one first, then a single checkpoint
%% environment. The hours are dropped whole (`drop/2'), never deleted from.
%% Returns the results of `Fun', main first.
delete(Main, Keys, Fun) ->
    #{ <<"db">> := DB } = hb_store:find(Main),
    First = Fun(DB, Keys),
    case {per_key(Main), split_keys(Keys)} of
        {[], _} -> [First];
        {_, {_, []}} -> [First];
        {Ckpts, {_, CkptKeys}} ->
            [First | [ Fun(CDB, CkptKeys) || C <- Ckpts, #{ <<"db">> := CDB } <- [hb_store:find(C)] ]]
    end.

%% @doc `{SlotKeys, CheckpointKeys}': the keys of `f' and `s' rows (and their
%% chunks) apart from the rest.
split_keys(Keys) ->
    lists:partition(fun(K) -> kind(K) =/= checkpoint end, Keys).

%%% Dropping hours

%% @doc Drop every hour but the current one that holds nothing needed, after
%% closing the ones that left the list at least `?CLOSE_AFTER_MS' ago.
%% `Ctx': `keep' => `fun(P) -> fun(Slot) -> boolean() end | all', whether
%% retention keeps a checkpoint slot of `P' (`all' when it does not judge
%% `P'). An hour is dropped once every checkpoint in it that retention keeps
%% is also in another hour or the main environment -- copied into the
%% current hour first if not. That is the whole rule: retention keeps every
%% live process's newest checkpoints (`store-retention-checkpoints', two at
%% least), so the next one the cold tier ships is always local until it has
%% shipped, and nothing waits on the cold tier. (An hour held until its
%% newest checkpoints shipped was held forever by any process that went idle
%% within `checkpoint-every-seconds' of its last shipped one: ~12 GB an hour.)
%% Returns `#{ dropped, closed, copied, copied_bytes, held }': `copied_bytes'
%% is what idle processes' kept checkpoints cost to carry forward, to set
%% beside what checkpoints cost to write when judging the hour's width.
drop(Main, Ctx) ->
    case cfg(Main) of
        Cfg = #{ hours := #{ width := W } } ->
            MainName = name(Main),
            Closed = close_left(Main, Cfg),
            Current = current(W),
            Candidates = lists:sort([ Id || Id <- hours(Main), Id < Current ]),
            lists:foldl(
                fun(Id, Acc = #{ dropped := D, copied := C, copied_bytes := CB, held := H }) ->
                    % An hour that cannot be opened (or the current one, to
                    % copy into) is held: its rows cannot be checked. Every
                    % other hour still drops, and the run goes on.
                    Result =
                        try drop_hour(Main, Cfg, Id, Current, Ctx)
                        catch error:{checkpoint_hour_unavailable, _, Unavailable} -> {held, {unavailable, Unavailable}}
                        end,
                    case Result of
                        {dropped, Copied, Bytes} ->
                            ok = call({leave, MainName, Id}),
                            Acc#{ dropped := D + 1, copied := C + Copied, copied_bytes := CB + Bytes };
                        {held, Why} -> Acc#{ held := [{Id, Why} | H] }
                    end
                end,
                #{ dropped => 0, closed => Closed, copied => 0, copied_bytes => 0, held => [] },
                Candidates);
        _ -> #{ dropped => 0, closed => 0, copied => 0, copied_bytes => 0, held => [] }
    end.

drop_hour(Main, Cfg, Id, Current, #{ keep := Keep }) ->
    Hour = open_hour(Cfg, Id),
    Procs = [ P || P <- names(Hour, <<"pstate">>), ?IS_ID(P) ],
    Held = [ {P, slots(Hour, P, <<"s">>), slots(Hour, P, <<"f">>)} || P <- Procs ],
    Into = writer(Main),
    Copies =
        [ copy(Hour, Into, P, Kinds, S)
        || {P, SS, FS} <- Held,
           KeepP <- [Keep(P)],
           S <- lists:usort(SS ++ FS),
           KeepP =:= all orelse KeepP(S),
           Kinds <- [[ K || {K, L} <- [{<<"f">>, FS}, {<<"s">>, SS}], lists:member(S, L) ]],
           not elsewhere(Main, Cfg, Id, P, Kinds, S, Current) ],
    Copied = lists:sum([ N || {N, _} <- Copies ]),
    Bytes = lists:sum([ B || {_, B} <- Copies ]),
    Copied > 0 andalso hb_store:flush([Into], #{}),
    Copied > 0 andalso
        ?event(store_retention, {checkpoint_hour_copied_forward, {hour, Id},
            {rows, Copied}, {bytes, Bytes}}),
    {dropped, Copied, Bytes}.

%% Whether every kind of slot `S' of `P' the hour `Id' holds is also in
%% another environment (the current hour included).
elsewhere(Main, Cfg, Id, P, Kinds, S, _Current) ->
    Gone = name(hour(Cfg, Id)),
    Others = [ St || St <- checkpoints(Main) ++ [Main], name(St) =/= Gone ],
    lists:all(
        fun(K) ->
            lists:any(
                fun(St) ->
                    case hb_store:read([St], #{ <<"read">> => key(P, K, S), <<"exact">> => true }, #{}) of
                        {ok, _} -> true;
                        _ -> false
                    end
                end,
                Others)
        end,
        Kinds).

%% Copy slot `S''s rows of `Kinds' (each with its chunks, the chunks first)
%% from the hour into `Into'. Returns `{Rows, Bytes}' copied.
copy(Hour, Into, P, Kinds, S) ->
    Each =
        [ begin
              Key = key(P, K, S),
              {ok, Head} = hb_store:read([Hour], #{ <<"read">> => Key, <<"exact">> => true }, #{}),
              Chunks =
                  case Head of
                      <<"pstate-chunks:", N/binary>> ->
                          [ {CK, V}
                          || I <- lists:seq(1, binary_to_integer(N)),
                             CK <- [<<Key/binary, ".", (integer_to_binary(I))/binary>>],
                             {ok, V} <- [hb_store:read([Hour], #{ <<"read">> => CK, <<"exact">> => true }, #{})] ];
                      _ -> []
                  end,
              [ ok = hb_store:write([Into], maps:from_list(G), #{}) || G <- groups(Chunks, ?COPY_GROUP) ],
              ok = hb_store:write([Into], #{ Key => Head }, #{}),
              {1 + length(Chunks), byte_size(Head) + lists:sum([ byte_size(V) || {_, V} <- Chunks ])}
          end
        || K <- Kinds ],
    {lists:sum([ N || {N, _} <- Each ]), lists:sum([ B || {_, B} <- Each ])}.

%% Close and remove the hours that left the list long enough ago.
close_left(Main, Cfg) ->
    MainName = name(Main),
    Now = erlang:monotonic_time(millisecond),
    Left =
        case ets:whereis(?TABLE) of
            undefined -> [];
            _ -> [ Id || [Id, T] <- ets:match(?TABLE, {{leaving, MainName, '$1'}, '$2'}),
                         Now - T >= ?CLOSE_AFTER_MS ]
        end,
    lists:foreach(
        fun(Id) ->
            Dir = name(hour(Cfg, Id)),
            ok = call({close, Dir}),
            _ = [ hb_file:delete(filename:join(hb_util:list(Dir), F))
                || F <- case hb_file:list_dir(Dir) of {ok, Fs} -> Fs; _ -> [] end ],
            _ = prim_file:del_dir(hb_util:list(Dir)),
            ok = call({left, MainName, Id})
        end,
        Left),
    length(Left).

names(Store, Path) ->
    case hb_store:list([Store], Path, #{}) of
        {ok, L} -> L;
        _ -> []
    end.

slots(Store, P, Kind) ->
    lists:usort([ I || N <- names(Store, <<"pstate/", P/binary, "/", Kind/binary>>),
                       I <- [catch binary_to_integer(N)], is_integer(I) ]).

key(P, Kind, S) ->
    <<"pstate/", P/binary, "/", Kind/binary, "/",
      (iolist_to_binary(io_lib:format("~12..0B", [S])))/binary>>.

groups([], _N) -> [];
groups(L, N) when length(L) =< N -> [L];
groups(L, N) -> {G, Rest} = lists:split(N, L), [G | groups(Rest, N)].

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

test_main(Tag) ->
    #{ <<"store-module">> => hb_store_lmdb, <<"capacity">> => 1024 * 1024 * 1024,
       <<"name">> => <<"cache-TEST/pstate-", Tag/binary, "-",
                       (integer_to_binary(erlang:unique_integer([positive])))/binary>> }.

resolve_test() ->
    Main = test_main(<<"resolve">>),
    Name = name(Main),
    Main = resolve(Main, #{}),
    ?assert(bucketed(Main)),
    Hour = writer(Main),
    ?assertEqual(<<Name/binary, "-checkpoints.h/",
                   (integer_to_binary(current(?DEFAULT_WIDTH)))/binary>>, name(Hour)),
    ?assertEqual([Hour, Main], stores_for(Main, <<"pstate/P/f/000000000001">>)),
    ?assertEqual([Main], stores_for(Main, <<"pstate/P/d/000000000001">>)),
    resolve(Main, #{ <<"process-checkpoint-bucket-seconds">> => false }),
    ?assertNot(bucketed(Main)),
    ?assertMatch([#{ <<"name">> := _ }], checkpoints(Main)),
    resolve(Main, #{ <<"process-checkpoint-store">> => false }),
    ?assertEqual([], checkpoints(Main)),
    ?assertEqual([Main], stores_for(Main, <<"pstate/P/f/000000000001">>)),
    ?assertEqual(Main, writer(Main)).

%% @doc An hour is dropped whole once it holds no last copy of a kept
%% checkpoint, and its directory goes with it; a kept one is copied into the
%% current hour first, chunks and all, and reads back the same; a checkpoint
%% nothing keeps goes with its hour.
hours_drop_test_() ->
    {timeout, 120, fun() ->
        Main = test_main(<<"hours">>),
        Main = resolve(Main, #{ <<"process-checkpoint-bucket-seconds">> => 1 }),
        Cfg = cfg(Main),
        Now = current(1),
        P = hb_util:human_id(crypto:strong_rand_bytes(32)),
        Q = hb_util:human_id(crypto:strong_rand_bytes(32)),
        Old1 = Now - 20,
        Old2 = Now - 10,
        Put = fun(Id, Rows) ->
            ok = call({add, name(Main), Id}),
            ok = hb_store:write([open_hour(Cfg, Id)], Rows, #{}),
            ok = hb_store:flush([open_hour(Cfg, Id)], #{})
        end,
        Big = crypto:strong_rand_bytes(9000),
        <<C1:4000/binary, C2:4000/binary, C3/binary>> = Big,
        % P: slot 10 in the oldest hour, kept, and nowhere else (chunked);
        % slot 20 in the next one. Q: slot 5 in the oldest hour, not kept.
        Put(Old1, #{ key(P, <<"s">>, 10) => <<"m10">>, key(P, <<"f">>, 10) => <<"pstate-chunks:3">>,
                     <<(key(P, <<"f">>, 10))/binary, ".1">> => C1,
                     <<(key(P, <<"f">>, 10))/binary, ".2">> => C2,
                     <<(key(P, <<"f">>, 10))/binary, ".3">> => C3,
                     key(Q, <<"s">>, 5) => <<"q5">>, key(Q, <<"f">>, 5) => <<"state-q5">> }),
        Put(Old2, #{ key(P, <<"s">>, 20) => <<"m20">>, key(P, <<"f">>, 20) => <<"state-20">> }),
        Keep = fun(X) when X == P -> fun(S) -> S >= 10 end; (_) -> fun(_) -> false end end,
        % Both go; P's slot 10 is copied first, slot 20 too; Q's is not kept.
        R2 = drop(Main, #{ keep => Keep }),
        ?assertMatch(#{ dropped := 2, held := [] }, R2),
        ?assert(maps:get(copied, R2) >= 6),
        ?assertEqual([], [ Id || Id <- hours(Main), Id < Now ]),
        {ok, M10} = read_exact(Main, key(P, <<"s">>, 10)),
        ?assertEqual(<<"m10">>, M10),
        {ok, <<"pstate-chunks:3">>, In} = read(Main, key(P, <<"f">>, 10), #{ <<"exact">> => true }),
        ?assertEqual(Big, iolist_to_binary(
            [ V || I <- [1, 2, 3],
                   {ok, V} <- [hb_store:read([In], #{ <<"read">> => <<(key(P, <<"f">>, 10))/binary, ".",
                                                         (integer_to_binary(I))/binary>>,
                                                     <<"exact">> => true }, #{})] ])),
        ?assertEqual({ok, <<"state-20">>}, read_exact(Main, key(P, <<"f">>, 20))),
        ?assertEqual({error, not_found}, read_exact(Main, key(Q, <<"f">>, 5))),
        % Closed and removed once they have been out of the list long enough.
        OldDir = hb_util:list(name(hour(Cfg, Old1))),
        ?assert(filelib:is_dir(OldDir)),
        [ ets:insert(?TABLE, {{leaving, name(Main), Id}, erlang:monotonic_time(millisecond) - ?CLOSE_AFTER_MS})
        || Id <- [Old1, Old2] ],
        R3 = drop(Main, #{ keep => Keep }),
        ?assertMatch(#{ closed := 2 }, R3),
        ?assertNot(filelib:is_dir(OldDir))
    end}.

%% @doc Retention end to end over checkpoint hours: a delta process with
%% checkpoints at 0, 10 and 20 in an old hour keeps its newest two (floor
%% 10). The run deletes the deltas below the floor from the main
%% environment, copies 10 and 20 out of the hour, and drops it; 0 goes with
%% it. Nothing in the hour was deleted by key.
hours_retention_test_() ->
    {timeout, 120, fun() ->
        Main = test_main(<<"hours-retention">>),
        Opts = #{ <<"store">> => [Main], <<"process-checkpoint-bucket-seconds">> => 1,
                  <<"store-retention-keep-seconds">> => 0, <<"store-retention-keep-slots">> => 0 },
        Main = resolve(Main, Opts),
        ok = hb_store:start([Main], #{}, #{}),
        Cfg = cfg(Main),
        P = hb_util:human_id(crypto:strong_rand_bytes(32)),
        Old = current(1) - 60,
        ok = call({add, name(Main), Old}),
        Hour = open_hour(Cfg, Old),
        ok = hb_store:write([Hour], maps:from_list(
            lists:append([ [{key(P, <<"s">>, S), <<>>}, {key(P, <<"f">>, S), <<"state">>}] || S <- [0, 10, 20] ])), #{}),
        ok = hb_store:flush([Hour], #{}),
        ok = hb_store:write([Main], maps:from_list(
            [ {key(P, <<"d">>, S), <<"delta">>} || S <- lists:seq(1, 29) ]), #{}),
        ok = hb_store:flush([Main], #{}),
        Report = hb_store_retention:retain(Opts),
        ?assertMatch(#{ status := ok, checkpoint_hours := #{ dropped := 1 } }, Report),
        ?assertEqual([], [ Id || Id <- hours(Main), Id =< Old ]),
        [ ?assertMatch({ok, _}, read_exact(Main, key(P, K, S))) || K <- [<<"s">>, <<"f">>], S <- [10, 20] ],
        ?assertEqual({error, not_found}, read_exact(Main, key(P, <<"f">>, 0))),
        ?assertEqual({error, not_found}, read_exact(Main, key(P, <<"d">>, 5))),
        ?assertMatch({ok, _}, read_exact(Main, key(P, <<"d">>, 15)))
    end}.

%% @doc A slot's or deliverer's forced commit on a fragmented main
%% environment stays as fast while a large checkpoint is being written as
%% when nothing is: the checkpoint's chunks wait in their own environment, so
%% the main one's commit carries none of them. Written into the main
%% environment instead, as before the split, every forced commit there
%% carried the chunks queued since the last one (paralith, 2026-12-02:
%% `lmdb_commit' 1-4 -> 17-63 ms). Both are measured and printed; the split
%% is held to within 3x (+5 ms) of the idle commit at the 95th percentile.
checkpoint_writes_never_hold_slot_commits_test_() ->
    {timeout, 600, fun() ->
        Main0 = test_main(<<"commit">>),
        Main = Main0#{ <<"capacity">> => 8 * 1024 * 1024 * 1024, <<"sync">> => false,
                       <<"flush-every">> => 0 },
        Main = resolve(Main, #{}),
        % The hour commits when a checkpoint is written, as on a node.
        Ckpt = writer(Main),
        ok = hb_store:start([Main], #{}, #{}),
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
%% to the environment's commits (an hour's: its own, after each write) until
%% the checkpoint is whole, then a commit; 20 MB a checkpoint, the last four
%% kept.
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
                            is_hour(Into) andalso hb_store:flush([Into], #{}),
                            timer:sleep(1)
                        end
                end,
                groups(Keys, 64)),
            hb_store:flush([Into], #{}),
            write_checkpoints(Into, Chunk, Stop, Round + 1)
    end.

percentile(Samples, P) ->
    Sorted = lists:sort(Samples),
    lists:nth(max(1, min(length(Sorted), round(P / 100 * length(Sorted)))), Sorted).
