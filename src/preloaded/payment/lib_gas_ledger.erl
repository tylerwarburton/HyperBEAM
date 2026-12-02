%%% @doc The state of a `gas-ledger@1.0' instance: ETS tables, their owner
%%% process, and write-behind durability to `hb_store'.
%%%
%%% One instance runs per `gas_node_name' in a VM. It holds five tables:
%%% <ul>
%%%   <li>`rows': the node's own counters (spent, grants spent, welcome grants,
%%%       pool spending, matches, IP limits). Every change marks the row
%%%       dirty; the owner writes dirty rows to the store at least every
%%%       second, and reads them all back when the instance starts.</li>
%%%   <li>`dirty': the keys of `rows' changed since the last flush.</li>
%%%   <li>`desk': an index of the gas desk's published state, rebuilt by the
%%%       owner every two seconds. Never written per request.</li>
%%%   <li>`usage': per-account, per-hour spending, for the read endpoints.
%%%       Not durable.</li>
%%%   <li>`cache': lookups the device remembers (process owners, published
%%%       key checks).</li>
%%% </ul>
%%% A conditional debit is one `ets:select_replace/2' on one row: it adds to
%%% the row only if the sum stays within a limit, atomically, so concurrent
%%% charges never overspend and never pass through a single process.
-module(lib_gas_ledger).
-export([instance/2, stop/1, flush/1, tick/1]).
-export([add_upto/4, take/4, add/3, get/3, sub/3, insert_new/2, put/3]).
-export([desk_get/3, desk_replace/2, usage_add/5]).
-export([cache_get/2, cache_put/3, cache_insert_new/3, cache_delete/2]).
-include("include/hb.hrl").

%% How often dirty rows are written to the store, and the desk is read.
-define(FLUSH_MS, 1000).
-define(TICK_MS, 2000).
%% Usage rows older than this many hours are dropped.
-define(USAGE_HOURS, 25).
%% The most rows written to the store in one batch.
-define(FLUSH_BATCH, 5000).

%%% Instances

%% @doc Return the instance for the node, starting it if needed. `OnTick' is
%% called by the owner as `OnTick(Instance, Opts)' once before the instance is
%% returned for the first time, and then every two seconds.
instance(Opts, OnTick) ->
    Name = name(Opts),
    case persistent_term:get({gas_ledger, Name}, undefined) of
        I = #{ owner := Owner } ->
            case is_process_alive(Owner) of
                true -> I;
                false -> start(Name, Opts, OnTick)
            end;
        undefined -> start(Name, Opts, OnTick)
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

spawn_owner(Name, RawOpts, OnTick) ->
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
                    rows => Table(set, [{write_concurrency, auto}, {read_concurrency, true}]),
                    dirty => Table(set, [{write_concurrency, auto}]),
                    desk => Table(set, [{read_concurrency, true}]),
                    usage => Table(set, [{write_concurrency, auto}]),
                    cache => Table(set, [{read_concurrency, true}, {write_concurrency, auto}]),
                    store => hb_opts:get(gas_store, hb_opts:get(store, no_store, Opts), Opts),
                    prefix => <<"gas-ledger/", (hb_util:encode(Name))/binary, "/r">>
                },
                Loaded = load(I, Opts),
                ?event(gas_ledger, {loaded, {name, Name}, {rows, Loaded}}),
                persistent_term:put({gas_ledger, Name}, I),
                catch OnTick(I, Opts),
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

loop(I, Opts, OnTick) ->
    receive
        flush ->
            catch do_flush(I, Opts),
            erlang:send_after(?FLUSH_MS, self(), flush),
            loop(I, Opts, OnTick);
        tick ->
            catch OnTick(I, Opts),
            catch prune_usage(I),
            erlang:send_after(?TICK_MS, self(), tick),
            loop(I, Opts, OnTick);
        {call, From, Ref, flush} ->
            From ! {Ref, catch do_flush(I, Opts)},
            loop(I, Opts, OnTick);
        {call, From, Ref, tick} ->
            From ! {Ref, catch OnTick(I, Opts)},
            loop(I, Opts, OnTick);
        {call, From, Ref, stop} ->
            persistent_term:erase({gas_ledger, maps:get(name, I)}),
            From ! {Ref, ok};
        _ ->
            loop(I, Opts, OnTick)
    end.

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

%% @doc Read every stored row into `rows'.
load(#{ rows := Rows, store := Store, prefix := Prefix }, Opts) ->
    case hb_store:list(Store, Prefix, Opts) of
        {ok, Children} ->
            lists:foldl(
                fun(Child, N) ->
                    case hb_store:read(Store, <<Prefix/binary, "/", Child/binary>>, Opts) of
                        {ok, Bin} when is_binary(Bin) ->
                            ets:insert(Rows, binary_to_term(Bin, [safe])),
                            N + 1;
                        _ -> N
                    end
                end,
                0,
                Children
            );
        _ -> 0
    end.

do_flush(I = #{ dirty := Dirty, rows := Rows, store := Store, prefix := Prefix }, Opts) ->
    case ets:select(Dirty, [{{'$1'}, [], ['$1']}], ?FLUSH_BATCH) of
        '$end_of_table' -> ok;
        {Keys, _Cont} ->
            Writes =
                lists:foldl(
                    fun(Key, Acc) ->
                        % Unmark before reading: a change after the read marks
                        % the row again, for the next flush.
                        ets:delete(Dirty, Key),
                        case ets:lookup(Rows, Key) of
                            [Row] -> Acc#{ path(Prefix, Key) => term_to_binary(Row) };
                            [] -> Acc
                        end
                    end,
                    #{},
                    Keys
                ),
            case map_size(Writes) of
                0 -> ok;
                _ -> hb_store:write(Store, Writes, Opts)
            end,
            case length(Keys) >= ?FLUSH_BATCH of
                true -> do_flush(I, Opts);
                false -> ok
            end
    end.

path(Prefix, Key) ->
    <<Prefix/binary, "/", (hb_util:encode(term_to_binary(Key)))/binary>>.

%%% Rows

%% @doc Add `Amount' to the integer row `Key' if the result is at most
%% `Limit'. A missing row counts as 0. Returns whether it was added.
add_upto(#{ rows := Rows, dirty := Dirty }, Key, Amount, Limit) ->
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
    Added andalso ets:insert(Dirty, {Key}),
    Added.

%% @doc Take `Amount' from the integer row `Key' if at least `Amount' is left.
%% A missing row is not taken from.
take(#{ rows := Rows, dirty := Dirty }, Key, Amount, Floor) ->
    Spec =
        [{{Key, '$1'}, [{'>=', {'-', '$1', Amount}, Floor}], [{{{const, Key}, {'-', '$1', Amount}}}]}],
    Taken = ets:select_replace(Rows, Spec) =:= 1,
    Taken andalso ets:insert(Dirty, {Key}),
    Taken.

%% @doc Add `Amount' to the integer row `Key', unconditionally.
add(#{ rows := Rows, dirty := Dirty }, Key, Amount) ->
    New = ets:update_counter(Rows, Key, Amount, {Key, 0}),
    ets:insert(Dirty, {Key}),
    New.

%% @doc Undo an `add_upto/4'.
sub(I, Key, Amount) -> add(I, Key, -Amount).

%% @doc Insert a row if `Key' has none. Returns whether it was inserted.
insert_new(#{ rows := Rows, dirty := Dirty }, Row) ->
    Inserted = ets:insert_new(Rows, Row),
    Inserted andalso ets:insert(Dirty, {element(1, Row)}),
    Inserted.

%% @doc Set a row.
put(#{ rows := Rows, dirty := Dirty }, Key, Value) ->
    ets:insert(Rows, {Key, Value}),
    ets:insert(Dirty, {Key}),
    ok.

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

%% Drop usage rows, hourly pool and node rows and remembered deliveries older
%% than `?USAGE_HOURS', and per-IP rows older than yesterday. Dropped rows stay
%% in the store (it has no delete) and are dropped again after a restart.
prune_usage(#{ usage := Usage, cache := Cache, rows := Rows }) ->
    Oldest = erlang:system_time(second) div 3600 - ?USAGE_HOURS,
    ets:select_delete(Usage, [{{{'$1', '_'}, '_', '_', '_'}, [{'<', '$1', Oldest}], [true]}]),
    ets:select_delete(Cache, [{{{delivered, '_', '_'}, '$1'}, [{'<', '$1', Oldest}], [true]}]),
    ets:select_delete(Rows, [{{{'_', poolhour, '$1', '_'}, '_'}, [{'<', '$1', Oldest}], [true]}]),
    ets:select_delete(Rows, [{{{'_', nodehour, '$1'}, '_'}, [{'<', '$1', Oldest}], [true]}]),
    % Daily IP counts: today's and yesterday's are kept.
    Yesterday = erlang:system_time(second) div 86400 - 1,
    ets:select_delete(Rows, [{{{'_', ipday, '_', '$1'}, '_'}, [{'<', '$1', Yesterday}], [true]}]),
    ets:select_delete(Rows, [{{{'_', v6day, '_', '$1'}, '_'}, [{'<', '$1', Yesterday}], [true]}]).

%%% Cache

cache_get(#{ cache := Cache }, Key) ->
    case ets:lookup(Cache, Key) of
        [{_, Value}] -> {ok, Value};
        [] -> not_found
    end.

cache_put(#{ cache := Cache }, Key, Value) ->
    ets:insert(Cache, {Key, Value}),
    ok.

cache_insert_new(#{ cache := Cache }, Key, Value) ->
    ets:insert_new(Cache, {Key, Value}).

cache_delete(#{ cache := Cache }, Key) ->
    ets:delete(Cache, Key),
    ok.
