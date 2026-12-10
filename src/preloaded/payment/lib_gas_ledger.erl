%%% @doc The state of a `gas-ledger@1.0' instance: ETS tables, their owner
%%% process, and write-behind durability to `hb_store'.
%%%
%%% One instance runs per `gas_node_name' in a VM. It holds five tables:
%%% <ul>
%%%   <li>`rows': the node's own counters (spent, grants spent, welcome grants,
%%%       pool spending, matches, IP limits). A change to a row that the
%%%       device calls durable marks it dirty; the owner writes dirty rows to
%%%       the store at least every second, and reads them all back when the
%%%       instance starts. Other rows (IP limits, hourly counts) live in
%%%       memory only, so nothing that grows with time reaches the store.</li>
%%%   <li>`dirty': the keys of `rows' changed since the last flush.</li>
%%%   <li>`gone': the keys of durable rows removed since the last flush, which
%%%       the flush deletes from the store (`remove/2').</li>
%%%   <li>`desk': an index of the gas desk's published state, rebuilt by the
%%%       owner every two seconds. Never written per request.</li>
%%%   <li>`usage': per-account, per-hour spending, for the read endpoints.
%%%       Not durable.</li>
%%%   <li>`cache': what the device remembers for a while (process owners,
%%%       published key checks, charged assignments). Every entry has an
%%%       expiry, and the owner drops expired entries, so the table is bounded
%%%       by the rate of new entries times their lifetime.</li>
%%% </ul>
%%% A conditional debit is one `ets:select_replace/2' on one row: it adds to
%%% the row only if the sum stays within a limit, atomically, so concurrent
%%% charges never overspend and never pass through a single process.
%%%
%%% `rows' is ordered by key, and every key is a tuple that begins with its
%%% ledger and its kind (`{real, <<"cfwd">>, Chain, Node}'). A select whose
%%% pattern binds those leading elements visits only the rows that begin with
%%% them, so its cost is the rows it matches, never the table. In a hashed
%%% table the same select read every row: releasing one gas chain read all of
%%% them (`lib_gas_chain:release/4'), on the computing, delivering and
%%% scheduling paths, and the rows grow with every chain in flight. On
%%% Paralith (2026-12-07; 316,689 chains in flight, ~2M rows) that was ~300 ms
%%% added to every slot that ended a chain, which held PUSD L1 to a few slots
%%% a second, and the owner's tick never finished a sweep before it was
%%% killed.
-module(lib_gas_ledger).
-export([instance/3, running/1, stop/1, flush/1, tick/1]).
-export([add_upto/4, take/4, add/3, get/3, sub/3, insert_new/2, put/3]).
-export([delete/2, take_row/2, remove/2, select/2, select/3, bump/3]).
-export([desk_get/3, desk_replace/2, usage_add/5]).
-export([cache_get/2, cache_put/3, cache_put/4, cache_insert_new/4, cache_delete/2]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%% How often dirty rows are written to the store, and the desk is read.
-define(FLUSH_MS, 1000).
-define(TICK_MS, 2000).
%% A tick's work (reading the desk, applying matches) runs in its own process,
%% and one that has not finished by then is killed: the owner itself never
%% waits on a read, so flushing rows to the store never stops behind one.
-define(TICK_DEADLINE_MS, 60000).
%% Usage rows older than this many hours are dropped.
-define(USAGE_HOURS, 25).
%% The most rows written to the store in one batch.
-define(FLUSH_BATCH, 5000).
%% The rows listed at a time when the instance starts (`load/2').
-define(LOAD_PAGE, 10000).

%%% Instances

%% @doc Return the instance for the node, starting it if needed. `OnTick' is
%% called as `OnTick(Instance, Opts)' once before the instance is returned for
%% the first time, and then every two seconds, in a worker of the owner's (one
%% at a time, killed after `gas_tick_deadline_ms', default 60 s).
%% `Durable(Key)' says whether a row is written to the store.
instance(Opts, OnTick, Durable) ->
    Name = name(Opts),
    case persistent_term:get({gas_ledger, Name}, undefined) of
        I = #{ owner := Owner } ->
            case is_process_alive(Owner) of
                true -> I;
                false -> start(Name, Opts, {OnTick, Durable})
            end;
        undefined -> start(Name, Opts, {OnTick, Durable})
    end.

%% @doc The node's instance if it is running, else `undefined': for callers
%% that are not the ledger and must never start one.
running(Opts) ->
    case persistent_term:get({gas_ledger, name(Opts)}, undefined) of
        I = #{ owner := Owner } ->
            case is_process_alive(Owner) of
                true -> I;
                false -> undefined
            end;
        undefined -> undefined
    end.

%% @doc The name of a node's instance: its `gas_node_name'.
name(Opts) ->
    hb_util:bin(hb_opts:get(gas_node_name, <<"node">>, Opts)).

start(Name, Opts, OnTick) ->
    hb_name:atomic(
        {gas_ledger, start, Name},
        fun() ->
            case persistent_term:get({gas_ledger, Name}, undefined) of
                I = #{ owner := Owner } ->
                    case is_process_alive(Owner) of
                        true -> I;
                        false -> spawn_owner(Name, Opts, OnTick)
                    end;
                undefined -> spawn_owner(Name, Opts, OnTick)
            end
        end
    ).

spawn_owner(Name, RawOpts, {OnTick, Durable}) ->
    Caller = self(),
    Ref = make_ref(),
    Opts = maps:without([<<"priv">>], RawOpts),
    Owner =
        spawn(
            fun() ->
                Table =
                    fun(Type, Extra) ->
                        ets:new(gas_ledger, [Type, public | Extra])
                    end,
                I = #{
                    name => Name,
                    owner => self(),
                    durable => Durable,
                    rows => new_rows(),
                    dirty => Table(set, [{write_concurrency, auto}]),
                    gone => Table(set, [{write_concurrency, auto}]),
                    desk => Table(set, [{read_concurrency, true}]),
                    usage => Table(set, [{write_concurrency, auto}]),
                    cache => Table(set, [{read_concurrency, true}, {write_concurrency, auto}]),
                    store => hb_opts:get(gas_store, hb_opts:get(store, no_store, Opts), Opts),
                    started => erlang:system_time(millisecond),
                    prefix => <<"gas-ledger/", (hb_util:encode(Name))/binary, "/r">>
                },
                Loaded = load(I, Opts),
                ?event(gas_ledger, {loaded, {name, Name}, {rows, Loaded}}),
                persistent_term:put({gas_ledger, Name}, I),
                first_tick(I, Opts, OnTick),
                Caller ! {Ref, I},
                erlang:send_after(?FLUSH_MS, self(), flush),
                erlang:send_after(?TICK_MS, self(), tick),
                loop(I, Opts, OnTick)
            end
        ),
    Mon = erlang:monitor(process, Owner),
    receive
        {Ref, I} ->
            erlang:demonitor(Mon, [flush]),
            I;
        {'DOWN', Mon, process, Owner, Reason} ->
            erlang:error({gas_ledger_start_failed, Reason})
    end.

%% The rows table: ordered by key, so a select that binds a key's leading
%% elements reads only the rows that begin with them (see the module doc).
new_rows() ->
    ets:new(gas_ledger, [ordered_set, public, {write_concurrency, auto}, {read_concurrency, true}]).

loop(I, Opts, OnTick) -> loop(I, Opts, OnTick, idle).

%% `Tick' is `idle' or the running worker: `{Pid, Mon, Started, Waiters,
%% Next}'. `Waiters' are the `tick/1' callers it answers; `Next' are callers
%% that asked while it ran, and get a tick that starts after they asked.
loop(I, Opts, OnTick, Tick) ->
    receive
        flush ->
            catch do_flush(I, Opts),
            erlang:send_after(?FLUSH_MS, self(), flush),
            loop(I, Opts, OnTick, Tick);
        tick ->
            erlang:send_after(?TICK_MS, self(), tick),
            loop(I, Opts, OnTick, tick_due(I, Opts, OnTick, Tick, []));
        {call, From, Ref, flush} ->
            From ! {Ref, catch do_flush(I, Opts)},
            loop(I, Opts, OnTick, Tick);
        {call, From, Ref, tick} ->
            loop(I, Opts, OnTick, tick_due(I, Opts, OnTick, Tick, [{From, Ref}]));
        {'DOWN', Mon, process, _Pid, Reason} when is_tuple(Tick), element(2, Tick) =:= Mon ->
            {_, _, _, Waiters, Next} = Tick,
            Res =
                case Reason of
                    {tick_done, R} -> R;
                    killed -> {error, tick_timeout};
                    Other -> {error, Other}
                end,
            [From ! {Ref, Res} || {From, Ref} <- Waiters],
            loop(I, Opts, OnTick,
                case Next of
                    [] -> idle;
                    _ -> start_tick(I, Opts, OnTick, Next)
                end);
        {call, From, Ref, stop} ->
            is_tuple(Tick) andalso exit(element(1, Tick), kill),
            persistent_term:erase({gas_ledger, maps:get(name, I)}),
            From ! {Ref, ok};
        _ ->
            loop(I, Opts, OnTick, Tick)
    end.

%% A tick is due: start one, or queue `Callers' for the one after the running
%% one. A worker past its deadline is killed; its 'DOWN' starts the next.
tick_due(I, Opts, OnTick, idle, Callers) ->
    start_tick(I, Opts, OnTick, Callers);
tick_due(_I, Opts, _OnTick, {Pid, Mon, Started, Waiters, Next}, Callers) ->
    Age = erlang:monotonic_time(millisecond) - Started,
    Deadline = hb_opts:get(gas_tick_deadline_ms, ?TICK_DEADLINE_MS, Opts),
    Age > Deadline andalso tick_timeout(Pid, Age),
    {Pid, Mon, Started, Waiters, Next ++ Callers}.

tick_timeout(Pid, Age) ->
    ?event(warning,
        {gas_ledger_tick_killed,
            {age_ms, Age},
            {stack, catch erlang:process_info(Pid, current_stacktrace)}}),
    catch hb_prometheus:inc(counter, gas_tick_timeouts_total, [], 1),
    exit(Pid, kill).

%% The tick before the instance is first returned, under the same deadline:
%% a read that hangs at start must not hold up the node's first gas check.
first_tick(I, Opts, OnTick) ->
    {Pid, Mon, Started, _, _} = start_tick(I, Opts, OnTick, []),
    Deadline = hb_opts:get(gas_tick_deadline_ms, ?TICK_DEADLINE_MS, Opts),
    receive
        {'DOWN', Mon, process, Pid, _} -> ok
    after Deadline ->
        tick_timeout(Pid, erlang:monotonic_time(millisecond) - Started),
        receive {'DOWN', Mon, process, Pid, _} -> ok end
    end.

start_tick(I, Opts, OnTick, Callers) ->
    {Pid, Mon} =
        spawn_monitor(
            fun() ->
                Res = (catch OnTick(I, Opts)),
                catch prune_usage(I),
                exit({tick_done, Res})
            end
        ),
    {Pid, Mon, erlang:monotonic_time(millisecond), Callers, []}.

call(#{ owner := Owner }, Msg) ->
    Ref = make_ref(),
    Mon = erlang:monitor(process, Owner),
    Owner ! {call, self(), Ref, Msg},
    receive
        {Ref, Res} ->
            erlang:demonitor(Mon, [flush]),
            Res;
        {'DOWN', Mon, process, Owner, Reason} ->
            {error, Reason}
    after 30000 ->
        erlang:demonitor(Mon, [flush]),
        {error, timeout}
    end.

%% @doc Write the dirty rows to the store now.
flush(I) -> call(I, flush).

%% @doc Run the owner's periodic work now: read the desk, apply matches.
tick(I) -> call(I, tick).

%% @doc Stop an instance without flushing, as a crash would: rows changed
%% since the last flush are lost, and the tables go with the owner. The next
%% call starts the instance again from the store.
stop(Opts) ->
    case persistent_term:get({gas_ledger, name(Opts)}, undefined) of
        undefined -> ok;
        I -> call(I, stop)
    end.

%%% Durability

%% @doc Read every stored row into `rows'. A ledger whose rows cannot be
%% listed does not start (`gas_ledger_start_failed'): starting empty would
%% forget every balance and grant, and fail open. A row that cannot be read
%% back (an atom this build has never seen, a broken value) is set aside with
%% a warning, never the reason the ledger does not start.
%%
%% The rows are where the flush writes them, the store's LMDB, and are read
%% from there with the NIF's cursor, a page of names at a time, and one `get'
%% each: every gas-gated request (every write's schedule hook, every deliverer,
%% `/prices') waits for the instance to start, and reading 20M rows one
%% `hb_store:read' at a time, through the whole store chain, kept Paralith
%% from admitting a write for 18 minutes after every restart (2026-12-10,
%% 3.35M chains in flight).
load(I = #{ store := Store, prefix := Prefix }, Opts) ->
    case lmdb_db(Store) of
        {ok, DB} -> load_pages(I, DB, <<Prefix/binary, "/">>, none, 0);
        none -> load_each(I, Opts)
    end.

%% The LMDB environment the rows are written to (`store_delete/2' deletes
%% from the same one), if the store has one.
lmdb_db(Store) ->
    Stores = hb_store:normalize_stores(case Store of L when is_list(L) -> L; M -> [M] end),
    case [S || S = #{ <<"store-module">> := hb_store_lmdb } <- Stores,
            maps:get(<<"read-only">>, S, false) =/= true] of
        [S | _] ->
            case catch hb_store:find(S) of
                #{ <<"db">> := DB } -> {ok, DB};
                _ -> none
            end;
        [] -> none
    end.

load_pages(I, DB, Child, From, N) ->
    Options = [{limit, ?LOAD_PAGE} | [{from, From} || From =/= none]],
    case elmdb:list(DB, Child, Options) of
        {ok, Names0} ->
            % `from' is inclusive: the page begins with the last name read.
            Names =
                case {From, Names0} of
                    {F, [F | Rest]} -> Rest;
                    _ -> Names0
                end,
            N2 =
                lists:foldl(
                    fun(Name, Acc) ->
                        Path = <<Child/binary, Name/binary>>,
                        load_row(I, Path, elmdb:get(DB, Path), Acc)
                    end,
                    N,
                    Names
                ),
            case Names of
                [] -> N2;
                _ -> load_pages(I, DB, Child, lists:last(Names), N2)
            end;
        {error, not_found} -> N;
        not_found -> N;
        Error -> erlang:error({gas_ledger_rows_unlisted, Error})
    end.

load_row(#{ rows := Rows, durable := Durable }, Path, Read, N) ->
    case Read of
        {ok, Bin} when is_binary(Bin) ->
            case catch binary_to_term(Bin, [safe]) of
                Row when is_tuple(Row), tuple_size(Row) == 2 ->
                    case Durable(element(1, Row)) of
                        true ->
                            ets:insert(Rows, Row),
                            N + 1;
                        false -> N
                    end;
                _ ->
                    ?event(warning, {gas_ledger_row_set_aside, {path, Path}}),
                    N
            end;
        _ -> N
    end.

%% A store with no LMDB (a test store): one read per row.
load_each(I = #{ store := Store, prefix := Prefix }, Opts) ->
    Children =
        case hb_store:list(Store, Prefix, Opts) of
            {ok, C} -> C;
            not_found -> [];
            {error, not_found} -> [];
            Error -> erlang:error({gas_ledger_rows_unlisted, Error})
        end,
    lists:foldl(
        fun(Child, N) ->
            Path = <<Prefix/binary, "/", Child/binary>>,
            load_row(I, Path, hb_store:read(Store, Path, Opts), N)
        end,
        0,
        Children
    ).

%% Write the dirty rows, then delete the removed ones.
do_flush(I, Opts) ->
    case flush_dirty(I, Opts) of
        ok -> flush_gone(I, Opts);
        Error -> Error
    end.

%% A row's dirty mark is cleared before the row is read, so that a change
%% after the read marks it again, and is put back if the write does not
%% succeed: a row is never unmarked until the store has it.
flush_dirty(I = #{ dirty := Dirty, rows := Rows, store := Store, prefix := Prefix }, Opts) ->
    case ets:select(Dirty, [{{'$1'}, [], ['$1']}], ?FLUSH_BATCH) of
        '$end_of_table' -> ok;
        {Keys, _Cont} ->
            Writes =
                lists:foldl(
                    fun(Key, Acc) ->
                        ets:delete(Dirty, Key),
                        case ets:lookup(Rows, Key) of
                            [Row] -> Acc#{ path(Prefix, Key) => term_to_binary(Row) };
                            [] -> Acc
                        end
                    end,
                    #{},
                    Keys
                ),
            Written =
                map_size(Writes) == 0 orelse
                    (catch hb_store:write(Store, Writes, Opts)) == ok,
            case {Written, length(Keys) >= ?FLUSH_BATCH} of
                {false, _} ->
                    ets:insert(Dirty, [{K} || K <- Keys]),
                    ?event(warning, {gas_ledger_flush_failed, {rows, length(Keys)}}),
                    {error, write_failed};
                {true, true} -> flush_dirty(I, Opts);
                {true, false} -> ok
            end
    end.

%% Delete from the store the durable rows removed since the last flush, in
%% the node's first writable LMDB store (where the rows are written). A key
%% that has a row again was put back after it was removed: it stays. A store
%% that cannot delete (no LMDB, an `elmdb' without `delete_batch/2') keeps
%% the rows: they come back at the next start, and are removed again then.
flush_gone(I = #{ gone := Gone, rows := Rows, store := Store, prefix := Prefix }, Opts) ->
    case ets:select(Gone, [{{'$1'}, [], ['$1']}], ?FLUSH_BATCH) of
        '$end_of_table' -> ok;
        {Keys, _Cont} ->
            Paths = [path(Prefix, K) || K <- Keys, not ets:member(Rows, K)],
            case Paths == [] orelse store_delete(Store, Paths) of
                Done when Done == true; Done == ok; Done == unsupported ->
                    [ets:delete(Gone, K) || K <- Keys],
                    case length(Keys) >= ?FLUSH_BATCH of
                        true -> flush_gone(I, Opts);
                        false -> ok
                    end;
                _ ->
                    ?event(warning, {gas_ledger_delete_failed, {rows, length(Paths)}}),
                    {error, delete_failed}
            end
    end;
flush_gone(_I, _Opts) -> ok.

store_delete(Store, Paths) ->
    Stores =
        hb_store:normalize_stores(
            case Store of
                L when is_list(L) -> L;
                M -> [M]
            end),
    Writable =
        [
            S
        ||
            S = #{ <<"store-module">> := hb_store_lmdb } <- Stores,
            maps:get(<<"read-only">>, S, false) =/= true
        ],
    _ = code:ensure_loaded(elmdb),
    case {Writable, erlang:function_exported(elmdb, delete_batch, 2)} of
        {[S | _], true} ->
            case catch elmdb:delete_batch(maps:get(<<"db">>, hb_store:find(S)), Paths) of
                {ok, _} -> ok;
                Error -> {error, Error}
            end;
        _ -> unsupported
    end.

path(Prefix, Key) ->
    <<Prefix/binary, "/", (hb_util:encode(term_to_binary(Key)))/binary>>.

%%% Rows

%% @doc Add `Amount' to the integer row `Key' if the result is at most
%% `Limit'. A missing row counts as 0. Returns whether it was added.
add_upto(I = #{ rows := Rows }, Key, Amount, Limit) ->
    Spec = [{{Key, '$1'}, [{'=<', {'+', '$1', Amount}, Limit}], [{{{const, Key}, {'+', '$1', Amount}}}]}],
    Added =
        case ets:select_replace(Rows, Spec) of
            1 -> true;
            0 ->
                % The row may be missing: create it at 0 (or find that another
                % process just did) and try once more.
                Amount =< Limit andalso
                    begin
                        ets:insert_new(Rows, {Key, 0}),
                        ets:select_replace(Rows, Spec) =:= 1
                    end
        end,
    Added andalso mark(I, Key),
    Added.

%% @doc Take `Amount' from the integer row `Key' if at least `Amount' is left.
%% A missing row is not taken from.
take(I = #{ rows := Rows }, Key, Amount, Floor) ->
    Spec =
        [{{Key, '$1'}, [{'>=', {'-', '$1', Amount}, Floor}], [{{{const, Key}, {'-', '$1', Amount}}}]}],
    Taken = ets:select_replace(Rows, Spec) =:= 1,
    Taken andalso mark(I, Key),
    Taken.

%% @doc Add `Amount' to the integer row `Key', unconditionally.
add(I = #{ rows := Rows }, Key, Amount) ->
    New = ets:update_counter(Rows, Key, Amount, {Key, 0}),
    mark(I, Key),
    New.

%% @doc Undo an `add_upto/4'.
sub(I, Key, Amount) -> add(I, Key, -Amount).

%% @doc Insert a row if `Key' has none. Returns whether it was inserted.
insert_new(I = #{ rows := Rows }, Row) ->
    Inserted = ets:insert_new(Rows, Row),
    Inserted andalso mark(I, element(1, Row)),
    Inserted.

%% @doc Set a row.
put(I = #{ rows := Rows }, Key, Value) ->
    ets:insert(Rows, {Key, Value}),
    mark(I, Key),
    ok.

%% @doc Delete a row. A durable row is deleted from the store too, at the
%% next flush (`remove/2').
delete(I, Key) -> remove(I, Key).

%% @doc Remove a row and return its value, or `undefined' if another caller
%% took it first: exactly one caller gets it. A durable row is deleted from
%% the store at the next flush.
take_row(I = #{ rows := Rows }, Key) ->
    case ets:take(Rows, Key) of
        [{_, Value}] ->
            gone(I, Key),
            Value;
        [] -> undefined
    end.

%% @doc Remove a row: from memory now, and, if it is durable, from the store
%% at the next flush, so that it is not given back at the next start.
remove(I = #{ rows := Rows }, Key) ->
    ets:delete(Rows, Key),
    gone(I, Key),
    ok.

gone(I = #{ durable := Durable, dirty := Dirty }, Key) ->
    case Durable(Key) of
        true ->
            ets:delete(Dirty, Key),
            case I of
                #{ gone := Gone } -> ets:insert(Gone, {Key});
                _ -> true
            end;
        false -> true
    end.

%% @doc Add to an integer row that exists, returning its new value, or
%% `undefined' when it has none (it was removed): a row is never created.
bump(I = #{ rows := Rows }, Key, Amount) ->
    try ets:update_counter(Rows, Key, Amount) of
        New ->
            mark(I, Key),
            New
    catch error:badarg -> undefined
    end.

%% @doc The rows that match an ETS match specification. A pattern that binds
%% the key's ledger and kind reads only those rows; one that leaves them
%% unbound reads the whole table.
select(#{ rows := Rows }, Spec) -> ets:select(Rows, Spec).

%% @doc At most `Limit' rows of `Spec' from the start, or the next page of a
%% previous one (`{continue, Cont}'): `{Matches, Next}' with `Next' the
%% continuation, or `done'. A sweep that pages through the rows a tick at a
%% time never reads them all at once (`lib_gas_chain:sweep/2').
select(_I, {continue, Cont}, _Limit) ->
    page(ets:select(Cont));
select(#{ rows := Rows }, Spec, Limit) when is_integer(Limit) ->
    page(ets:select(Rows, Spec, Limit)).

page('$end_of_table') -> {[], done};
page({Matches, '$end_of_table'}) -> {Matches, done};
page({Matches, Cont}) -> {Matches, Cont}.

%% Mark a durable row for the next flush.
mark(#{ dirty := Dirty, durable := Durable }, Key) ->
    case Durable(Key) of
        true -> ets:insert(Dirty, {Key});
        false -> true
    end.

%% @doc The value of a row, or `Default'.
get(#{ rows := Rows }, Key, Default) ->
    case ets:lookup(Rows, Key) of
        [{_, Value}] -> Value;
        [Row] -> Row;
        [] -> Default
    end.

%%% Desk index

%% @doc A value from the desk index, or `Default'.
desk_get(#{ desk := Desk }, Key, Default) ->
    case ets:lookup(Desk, Key) of
        [{_, Value}] -> Value;
        [] -> Default
    end.

%% @doc Replace the desk index with `Entries': insert them, then drop the
%% keys that are no longer present. Readers see a key's old or new value,
%% never a missing one, while it is replaced.
desk_replace(#{ desk := Desk }, Entries) ->
    Old = ets:select(Desk, [{{'$1', '_'}, [], ['$1']}]),
    ets:insert(Desk, Entries),
    New = maps:from_list([{K, true} || {K, _} <- Entries]),
    lists:foreach(
        fun(K) ->
            case maps:is_key(K, New) of
                true -> ok;
                false -> ets:delete(Desk, K)
            end
        end,
        Old
    ).

%%% Usage

%% @doc Count a charge in the account's usage for the current hour.
usage_add(#{ usage := Usage }, Hour, Account, Display, Units) ->
    Key = {Hour, Account},
    ets:update_counter(Usage, Key, [{2, Units}, {3, 1}], {Key, 0, 0, Display}),
    ok.

%% Drop expired cache entries; usage rows and hourly pool and node rows older
%% than `?USAGE_HOURS'; per-IP rows older than yesterday; and free-transfer
%% counts older than two minutes. None of these is durable. Each select names
%% one ledger and one kind, so it reads only those rows (`new_rows/0'): the
%% rows a select of several patterns reads span all of them.
prune_usage(#{ usage := Usage, cache := Cache, rows := Rows }) ->
    Now = erlang:system_time(millisecond),
    ets:select_delete(Cache, [{{'_', '_', '$1'}, [{is_integer, '$1'}, {'<', '$1', Now}], [true]}]),
    Minute = erlang:system_time(second) div 60,
    Oldest = erlang:system_time(second) div 3600 - ?USAGE_HOURS,
    ets:select_delete(Usage, [{{{'$1', '_'}, '_', '_', '_'}, [{'<', '$1', Oldest}], [true]}]),
    % Daily IP counts: today's and yesterday's are kept.
    Yesterday = erlang:system_time(second) div 86400 - 1,
    [
        ets:select_delete(Rows, [Spec])
    ||
        L <- ledgers(Rows),
        Spec <- [
            {{{L, freeq, '_', '_', '$1'}, '_'}, [{'<', '$1', Minute - 1}], [true]},
            {{{L, poolhour, '$1', '_'}, '_'}, [{'<', '$1', Oldest}], [true]},
            {{{L, nodehour, '$1'}, '_'}, [{'<', '$1', Oldest}], [true]},
            {{{L, ipday, '_', '$1'}, '_'}, [{'<', '$1', Yesterday}], [true]},
            {{{L, v6day, '_', '$1'}, '_'}, [{'<', '$1', Yesterday}], [true]}
        ]
    ],
    ok.

%% The ledgers the rows begin with, read from the ordered table itself: one
%% lookup per ledger and key size, never a walk of the rows. Keys of one size
%% and ledger are contiguous (tuples order by size, then element by element),
%% and a kind is an atom or a printable binary, both below `<<255>>', so
%% `{L, <<255>>, 0, ...}' of a key's size lies past every key of that block.
%% A key that is not shaped so is stepped past one at a time.
ledgers(Rows) -> ledgers(Rows, ets:first(Rows), #{}).

ledgers(_Rows, '$end_of_table', Seen) -> maps:keys(Seen);
ledgers(Rows, Key, Seen) when is_tuple(Key), tuple_size(Key) >= 2 ->
    L = element(1, Key),
    Past = list_to_tuple([L, <<255>> | lists:duplicate(tuple_size(Key) - 2, 0)]),
    Next =
        case ets:next(Rows, Past) of
            N when N =/= '$end_of_table', N =< Key -> ets:next(Rows, Key);
            N -> N
        end,
    ledgers(Rows, Next, Seen#{ L => true });
ledgers(Rows, Key, Seen) -> ledgers(Rows, ets:next(Rows, Key), Seen).

%%% Cache

%% @doc A remembered value, or `not_found' once it has expired.
cache_get(#{ cache := Cache }, Key) ->
    case ets:lookup(Cache, Key) of
        [{_, Value, Expires}] ->
            case live(Expires, erlang:system_time(millisecond)) of
                true -> {ok, Value};
                false -> not_found
            end;
        [] -> not_found
    end.

%% @doc Remember a value for `TTL' milliseconds, or for good (`infinity').
cache_put(I, Key, Value) -> cache_put(I, Key, Value, infinity).
cache_put(#{ cache := Cache }, Key, Value, TTL) ->
    ets:insert(Cache, {Key, Value, expires(TTL)}),
    ok.

%% @doc Remember a value unless a live one is remembered. Returns whether it
%% was remembered.
cache_insert_new(#{ cache := Cache }, Key, Value, TTL) ->
    Row = {Key, Value, expires(TTL)},
    ets:insert_new(Cache, Row) orelse
        begin
            Now = erlang:system_time(millisecond),
            ets:select_replace(Cache,
                [{{Key, '_', '$1'}, [{is_integer, '$1'}, {'<', '$1', Now}], [{const, Row}]}]) =:= 1
        end.

expires(infinity) -> infinity;
expires(TTL) -> erlang:system_time(millisecond) + TTL.

live(infinity, _Now) -> true;
live(Expires, Now) -> Expires >= Now.

cache_delete(#{ cache := Cache }, Key) ->
    ets:delete(Cache, Key),
    ok.

%%% Tests

%% @doc A tick that never returns does not stop the owner: rows still flush to
%% the store while it hangs, it is killed at its deadline, and the next tick
%% runs. (2026-12-06: a desk read hung the owner on the live Paralith node for
%% four hours; no deposit was credited and no row was flushed.)
hung_tick_never_stops_the_owner_test() ->
    Store = hb_test_utils:test_store(hb_store_lmdb),
    Name = <<"hung-tick-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    % Binary keys, as a node's config has them: `hb_opts:get/3' canonicalises
    % an atom key to its dashed binary and never matches an atom-keyed map.
    Opts = #{ <<"gas-node-name">> => Name, <<"gas-store">> => Store, <<"gas-tick-deadline-ms">> => 300 },
    Test = self(),
    OnTick =
        fun(_I, _) ->
            Test ! {ticked, self()},
            case persistent_term:get({hung_tick, Name}, false) of
                true -> receive never -> ok end;
                false -> ok
            end
        end,
    I = instance(Opts, OnTick, fun(_) -> true end),
    receive {ticked, _} -> ok after 1000 -> error(no_first_tick) end,
    persistent_term:put({hung_tick, Name}, true),
    Hung = spawn(fun() -> Test ! {hung_result, tick(I)} end),
    receive {ticked, _} -> ok after 5000 -> error(no_hung_tick) end,
    true = add_upto(I, {real, spent, <<"a">>, <<"t">>}, 50, 100),
    ?assertEqual(ok, flush(I)),
    Reloaded = I#{ rows => ets:new(reloaded, [set, public]) },
    ?assertEqual(1, load(Reloaded, Opts)),
    ?assertEqual(50, get(Reloaded, {real, spent, <<"a">>, <<"t">>}, 0)),
    receive {hung_result, R} -> ?assertEqual({error, tick_timeout}, R) after 10000 -> error({still_hung, Hung}) end,
    persistent_term:put({hung_tick, Name}, false),
    ?assertEqual(ok, tick(I)),
    stop(Opts),
    persistent_term:erase({hung_tick, Name}).

%% @doc The owner's prune reads only the rows it prunes, however many other
%% rows the ledger holds, and still prunes them. (2026-12-07: in a hashed
%% table each of its five selects read all ~2M rows on Paralith, every tick.)
prune_reads_only_its_rows_test() ->
    Table = fun() -> ets:new(gas_ledger_test, [set, public]) end,
    I = #{ rows => new_rows(), usage => Table(), cache => Table() },
    Rows = maps:get(rows, I),
    ets:insert(Rows, [{{real, <<"cslot">>, <<"p">>, N}, #{}} || N <- lists:seq(1, 300000)]),
    Minute = erlang:system_time(second) div 60,
    Day = erlang:system_time(second) div 86400,
    Old = [{real, freeq, <<"t">>, <<"w">>, Minute - 5}, {shadow, ipday, <<"ip">>, Day - 3}],
    Fresh = [{real, freeq, <<"t">>, <<"w">>, Minute}, {shadow, ipday, <<"ip">>, Day}],
    ets:insert(Rows, [{K, 1} || K <- Old ++ Fresh]),
    {Us, _} = timer:tc(fun() -> [prune_usage(I) || _ <- lists:seq(1, 20)] end),
    ?assertEqual([], [K || K <- Old, ets:member(Rows, K)]),
    ?assertEqual(Fresh, [K || K <- Fresh, ets:member(Rows, K)]),
    ?assertEqual(300004 - length(Old), ets:info(Rows, size)),
    ?assertMatch(N when N < 1000000, Us).

%% @doc The prune finds every ledger the rows begin with, a ledger no code
%% names included, among keys of every size and 300,000 rows of another
%% ledger, without reading those rows.
prune_finds_a_ledger_never_named_test() ->
    Table = fun() -> ets:new(gas_ledger_test, [set, public]) end,
    I = #{ rows => new_rows(), usage => Table(), cache => Table() },
    Rows = maps:get(rows, I),
    ets:insert(Rows, [{{real, <<"cslot">>, <<"p">>, N}, #{}} || N <- lists:seq(1, 300000)]),
    Minute = erlang:system_time(second) div 60,
    Day = erlang:system_time(second) div 86400,
    Novel = <<"never-named">>,
    Old = [{Novel, freeq, <<"t">>, <<"w">>, Minute - 5}, {Novel, ipday, <<"ip">>, Day - 3},
        {zzz, v6day, <<"p">>, Day - 3}],
    Fresh = [{Novel, ipday, <<"ip">>, Day}, {Novel, crecent_n}, {Novel, <<255, 1>>, 0, 0}],
    ets:insert(Rows, [{K, 1} || K <- Old ++ Fresh] ++ [{not_a_tuple, 1}, {{solo}, 1}]),
    ?assertEqual(lists:sort([real, zzz, Novel]), lists:sort(ledgers(Rows))),
    {Us, _} = timer:tc(fun() -> [ledgers(Rows) || _ <- lists:seq(1, 1000)] end),
    prune_usage(I),
    ?assertEqual([], [K || K <- Old, ets:member(Rows, K)]),
    ?assertEqual(Fresh, [K || K <- Fresh, ets:member(Rows, K)]),
    ?assertMatch(N when N < 1000000, Us).

%% @doc A flush whose write fails keeps its rows dirty, and the next flush
%% writes them: a row is never lost because one write failed.
failed_flush_is_retried_test() ->
    Table = fun(Type) -> ets:new(gas_ledger_test, [Type, public]) end,
    Good = hb_test_utils:test_store(hb_store_lmdb),
    I = #{
        rows => Table(set),
        dirty => Table(set),
        durable => fun(_) -> true end,
        store => #{ <<"store-module">> => no_such_store },
        prefix => <<"gas-ledger/test/r">>
    },
    true = add_upto(I, {real, spent, <<"a">>, <<"t">>}, 50, 100),
    ok = put(I, {real, matched_once, <<"a">>}, 7),
    ?assertMatch({error, _}, do_flush(I, #{})),
    ?assertEqual(2, ets:info(maps:get(dirty, I), size)),
    ?assertEqual(ok, do_flush(I#{ store => Good }, #{})),
    ?assertEqual(0, ets:info(maps:get(dirty, I), size)),
    Loaded = I#{ rows => Table(set), store => Good },
    ?assertEqual(2, load(Loaded, #{})),
    ?assertEqual(50, get(Loaded, {real, spent, <<"a">>, <<"t">>}, 0)),
    ?assertEqual(7, get(Loaded, {real, matched_once, <<"a">>}, 0)).
