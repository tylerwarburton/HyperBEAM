%%% @doc What a process reads of another process while it computes a slot.
%%%
%%% A Lua process can read another process's published state from inside its
%%% computation: `ao.resolve("/<pid>~process@1.0/now/<key>")'. Read as `now',
%%% the answer is whatever the computing node holds of that process at the
%%% moment it computes, so two nodes computing the same slot can disagree, and
%%% a node that replays the slot later cannot reproduce it at all (the Loan
%%% Wolf hub's `Market.Register': public listed a market from its own view of
%%% it; a replica on RNG, which held no such view, refused it, and every push
%%% the listing caused was refused for good, 2026-12-13).
%%%
%%% So a read during a slot is a read AS OF that slot: the other process's
%%% state after the longest prefix of its slots whose assignment timestamps
%%% are all below the reader's own assignment's timestamp. That is a function
%%% of two signed schedules, so every node that computes the slot, live or
%%% replaying it, reads the same thing.
%%%
%%% The prefix ends at the target's first slot stamped at or after the
%%% reader's. When the target has no such slot yet, the prefix is every slot
%%% it holds, but only if no more can arrive below the reader's time:
%%%
%%%   - On the reader's own scheduler that is so the moment the reader is
%%%     assigned. A scheduler stamps every assignment, of every process, later
%%%     than the one before (`dev_scheduler_server:scheduler_time/0'), so a
%%%     slot assigned after the reader is stamped after it.
%%%   - On another scheduler it is not known until the target holds a slot
%%%     stamped at or after the reader's. Until then the read is `not_yet'
%%%     (`error({process_as_of_not_yet, Why})'), and the slot is not computed:
%%%     a live node and a replica both wait, rather than guess.
%%%
%%% The schedule and the computation of the target come from a source
%%% (`process-as-of-source'), the one thing that differs between a live node
%%% and a replica: a live node reads the target from its own scheduler and
%%% computes it as it computes any process (`live_source/1'); a replica reads
%%% only what it verified (`lib_bridge_replica:as_of_source/2'). Which slot
%%% is read, and what is read of it, is decided here, once, for both.
%%%
%%% Reads of a process's own state, and reads outside a slot, are not changed.
-module(lib_process_asof).
-export([reader/3, path/1, read/4, not_yet/1]).
-export([node_message/4, not_yet_error_result/1]).
-export([live_source/1, scheduler/2, forget/2]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%% Each target's running maximum of its assignment timestamps, slot by slot,
%% per source: `{{Tag, Target, Slot}, MaxTs}', and `{{Tag, Target, top}, Slot}'.
%% The prefix of a target that ends below a time `T' ends where the running
%% maximum first reaches `T', so finding it is a search of an ordered table,
%% not a walk of the schedule on every read.
-define(PM, lib_process_asof_pm).
%% How long a live read waits for an assignment of its own scheduler that was
%% stamped before the reader but is not written yet.
-define(SETTLE_MS, 5000).

%% @doc The reader of a slot: its process, its scheduler and its assignment's
%% timestamp, or `undefined' outside a process slot.
reader(Base, Req, Opts) ->
    try
        Proc = hb_maps:get(<<"process">>, Base, not_found, Opts),
        true = is_map(Proc),
        T = hb_util:int(hb_maps:get(<<"timestamp">>, Req, not_found, Opts)),
        _ = hb_util:int(hb_maps:get(<<"slot">>, Req, not_found, Opts)),
        #{
            process => lib_process:process_id(Base, #{}, Opts),
            scheduler => scheduler(Proc, Opts),
            timestamp => T
        }
    catch _:_ -> undefined
    end.

%% @doc The scheduler a process definition names first, as an address.
scheduler(Proc, Opts) ->
    Raw =
        hb_ao:get_first(
            [{Proc, <<"scheduler">>}, {Proc, <<"scheduler-location">>}],
            undefined,
            Opts#{ <<"hashpath">> => ignore }
        ),
    case Raw of
        [First | _] -> hb_util:human_id(string:trim(First));
        B when is_binary(B) ->
            [First | _] = binary:split(B, <<",">>, [global, trim_all]),
            hb_util:human_id(string:trim(First));
        _ -> undefined
    end.

%% @doc `{Target, Keys}' when `Path' reads a process's published state `now',
%% else `false'.
path(<<"/", Path/binary>>) -> path(Path);
path(Path) when is_binary(Path) ->
    case binary:split(Path, <<"/">>, [global]) of
        [Head, <<"now">> | Keys] ->
            case binary:split(Head, <<"~">>) of
                [Target, <<"process@1.0">>] when ?IS_ID(Target) ->
                    {Target, [ K || K <- Keys, K =/= <<>> ]};
                _ -> false
            end;
        _ -> false
    end;
path(_) -> false.

%% @doc `{ok, Value}' of `Keys' in `Target''s state as of the reader's slot,
%% `not_found' when it had none, or `passthrough' for a read this module does
%% not change. Raises `{process_as_of_not_yet, Why}' when it cannot be known
%% yet.
read(_Target, _Keys, undefined, _Opts) -> passthrough;
read(Target, _Keys, #{ process := Target }, _Opts) -> passthrough;
read(Target, Keys, #{ timestamp := T, scheduler := ReaderSched }, Opts) ->
    Source = source(Opts),
    case (maps:get(definition, Source))(Target) of
        not_found -> not_found;
        {not_yet, Why} -> not_yet_error(Why);
        {ok, Def} ->
            Same = ReaderSched =/= undefined andalso scheduler(Def, Opts) =:= ReaderSched,
            case slot(Source, Target, T, Same) of
                -1 -> not_found;
                N ->
                    case (maps:get(state, Source))(Target, N) of
                        {ok, State} -> value(State, Keys, Opts);
                        {not_yet, Why} -> not_yet_error(Why);
                        _ ->
                            not_yet_error(<<"cannot compute ", Target/binary, " at slot ",
                                (integer_to_binary(N))/binary>>)
                    end
            end
    end.

value(State, [], _Opts) -> {ok, State};
value(State, Keys, Opts) ->
    case hb_ao:get(hb_path:to_binary(Keys), State, not_found,
            Opts#{ <<"hashpath">> => ignore }) of
        not_found -> not_found;
        Value -> {ok, Value}
    end.

%% The last slot of `Target' read as of time `T': the slot before its first
%% stamped at or after `T', or its last when there is none and no more can
%% come below `T'; -1 when that is before its first slot.
slot(Source, Target, T, Same) ->
    case (maps:get(head, Source))(Target, T, Same) of
        {not_yet, Why} -> not_yet_error(Why);
        Head ->
            Tag = maps:get(tag, Source),
            Stamp = maps:get(timestamp, Source),
            case first_at_or_after(Tag, Target, T, Head, Stamp) of
                {found, S} -> S - 1;
                none when Same -> Head;
                none ->
                    not_yet_error(<<Target/binary, " holds no slot at or after ",
                        (integer_to_binary(T))/binary, " yet">>)
            end
    end.

%% The first slot at or below `Head' stamped at or after `T': where the
%% running maximum of the stamps first reaches `T'.
first_at_or_after(_Tag, _Target, _T, Head, _Stamp) when Head < 0 -> none;
first_at_or_after(Tag, Target, T, Head, Stamp) ->
    ensure_table(),
    case select(Tag, Target, T, Head) of
        {found, S} -> {found, S};
        none ->
            case extend(Tag, Target, T, Head, Stamp) of
                false -> none;
                true -> select(Tag, Target, T, Head)
            end
    end.

select(Tag, Target, T, Head) ->
    Spec = [{{{Tag, Target, '$1'}, '$2'},
        [{is_integer, '$1'}, {'=<', '$1', Head}, {'>=', '$2', T}], ['$1']}],
    case ets:select(?PM, Spec, 1) of
        {[S], _} -> {found, S};
        '$end_of_table' -> none
    end.

%% Learn the stamps past what is known, up to `Head', stopping at the first
%% that reaches `T'. `true' when one was learned.
extend(Tag, Target, T, Head, Stamp) ->
    Top =
        case ets:lookup(?PM, {Tag, Target, top}) of
            [{_, Slot}] -> Slot;
            [] -> -1
        end,
    Prev =
        case Top of
            -1 -> 0;
            _ -> ets:lookup_element(?PM, {Tag, Target, Top}, 2)
        end,
    extend(Tag, Target, T, Head, Stamp, Top + 1, Prev).

extend(_Tag, _Target, _T, Head, _Stamp, S, _Max) when S > Head -> false;
extend(Tag, Target, T, Head, Stamp, S, Max) ->
    Max2 = max(Max, Stamp(Target, S)),
    ets:insert(?PM, {{Tag, Target, S}, Max2}),
    ets:insert(?PM, {{Tag, Target, top}, S}),
    case Max2 >= T of
        true -> true;
        false -> extend(Tag, Target, T, Head, Stamp, S + 1, Max2)
    end.

%% @doc Forget what was learned of `Target''s stamps under `Tag' (a replica
%% whose verified store was reset).
forget(Tag, Target) ->
    ensure_table(),
    ets:match_delete(?PM, {{Tag, Target, '_'}, '_'}),
    ok.

ensure_table() ->
    case ets:whereis(?PM) of
        undefined ->
            Caller = self(),
            spawn(fun() ->
                try ets:new(?PM, [named_table, public, ordered_set,
                        {read_concurrency, true}, {write_concurrency, true}])
                catch error:badarg -> ok
                end,
                Caller ! {?PM, ready},
                receive never -> ok end
            end),
            receive {?PM, ready} -> ok after 5000 -> ok end;
        _ -> ok
    end.

%% @doc The node message a slot's `ao' library reads (`dev_lua_lib'): with
%% the reader of the slot, so a read of another process is as of the slot.
node_message(true, Base, Req, Opts) ->
    case reader(Base, Req, Opts) of
        undefined -> Opts;
        Reader -> Opts#{ <<"process-as-of-reader">> => Reader }
    end;
node_message(false, _Base, _Req, Opts) -> Opts.

%% @doc What a Lua device answers for a slot that read another process it
%% cannot know yet: not a result. The slot is computed again later, by this
%% node and by any replica alike.
not_yet_error_result(Why) ->
    {error, #{ <<"status">> => 503, <<"not-yet">> => true, <<"body">> => Why }}.

%% @doc Whether `Reason' is, or carries, a read that cannot be known yet:
%% `{true, Why}' or `false'.
not_yet({process_as_of_not_yet, Why}) -> {true, Why};
not_yet(T) when is_tuple(T) -> not_yet(tuple_to_list(T));
not_yet([H | Rest]) ->
    case not_yet(H) of
        {true, Why} -> {true, Why};
        false -> not_yet(Rest)
    end;
not_yet(M) when is_map(M) -> not_yet(maps:values(M));
not_yet(_) -> false.

not_yet_error(Why) -> erlang:error({process_as_of_not_yet, Why}).

%%% Sources

source(Opts) ->
    case hb_opts:get(<<"process-as-of-source">>, undefined, Opts) of
        Source when is_map(Source) -> Source;
        _ -> live_source(Opts)
    end.

%% @doc The source of a live node: the target's schedule from this node's
%% scheduler, and the target computed as the node computes any process. A
%% target this node does not schedule is read from a replica of it, as a
%% follower reads one (`lib_bridge_replica:as_of_source/3').
%%
%% The scheduler's cache is read by its layout, as `lib_bridge_replica' reads
%% it: the scheduler is another package. An assignment no longer held here is
%% read from the cold tier, as the scheduler reads it.
live_source(Opts) ->
    SOpts = scheduler_opts(Opts),
    Local = fun(Target) -> local(Target, SOpts, Opts) end,
    Remote = fun() -> remote_source(Opts) end,
    #{
        tag => node,
        definition =>
            fun(Target) ->
                case Local(Target) of
                    {ok, Def} -> {ok, Def};
                    false -> (maps:get(definition, Remote()))(Target)
                end
            end,
        head =>
            fun(Target, T, Same) ->
                case Local(Target) of
                    {ok, _} ->
                        settle(Target, T, Same),
                        case assignment_slots(Target, SOpts) of
                            [] -> -1;
                            Slots -> lists:max(Slots)
                        end;
                    false -> (maps:get(head, Remote()))(Target, T, Same)
                end
            end,
        timestamp =>
            fun(Target, S) ->
                case Local(Target) of
                    {ok, _} ->
                        {ok, A} = assignment(Target, S, SOpts, Opts),
                        hb_util:int(hb_maps:get(<<"timestamp">>, A, 0, Opts));
                    false -> (maps:get(timestamp, Remote()))(Target, S)
                end
            end,
        state =>
            fun(Target, N) ->
                case Local(Target) of
                    {ok, Def} ->
                        case hb_ao:resolve(Def,
                                #{ <<"path">> => <<"compute">>, <<"slot">> => N },
                                Opts#{ <<"hashpath">> => ignore }) of
                            {ok, State} -> {ok, State};
                            Other -> Other
                        end;
                    false -> (maps:get(state, Remote()))(Target, N)
                end
            end
    }.

scheduler_opts(Opts) ->
    Opts#{
        <<"store">> =>
            hb_opts:get(scheduler_store, hb_opts:get(store, no_viable_store, Opts), Opts)
    }.

assignments_path(Target) ->
    hb_path:to_binary([<<"~scheduler@1.0">>, <<"assignments">>, Target]).

assignment_slots(Target, SOpts) ->
    hb_cache:list_numbered(assignments_path(Target), SOpts).

assignment(Target, S, SOpts, Opts) ->
    Path = hb_path:to_binary([assignments_path(Target), integer_to_binary(S)]),
    case hb_cache:read(Path, SOpts) of
        {ok, A} -> {ok, hb_cache:ensure_all_loaded(A, SOpts)};
        _ ->
            case hb_store_cold:read_assignment(Target, S, Opts) of
                {ok, Cold} -> {ok, hb_cache:ensure_all_loaded(Cold, Opts)};
                not_found -> not_found
            end
    end.

%% The target's definition when this node schedules it (its assignments are
%% in this node's scheduler cache), else `false'.
local(Target, SOpts, Opts) ->
    case assignment_slots(Target, SOpts) of
        [] -> false;
        _ ->
            case hb_cache:read(Target, SOpts) of
                {ok, Def} -> {ok, hb_cache:ensure_all_loaded(Def, SOpts)};
                _ ->
                    case hb_cache:read(Target, Opts) of
                        {ok, Def} -> {ok, hb_cache:ensure_all_loaded(Def, Opts)};
                        _ -> false
                    end
            end
    end.

%% A target on another scheduler, through a replica of it, located by the
%% schedulers this node knows (`scheduler-admission' peers).
remote_source(Opts) ->
    lib_bridge_replica:as_of_source(Opts, replica_dir(Opts),
        fun(Target) ->
            case hb_cache:read(Target, Opts) of
                {ok, Def} ->
                    location(scheduler(hb_cache:ensure_all_loaded(Def, Opts), Opts), Opts);
                _ -> undefined
            end
        end).

location(undefined, _Opts) -> undefined;
location(S, Opts) ->
    Peers =
        case hb_opts:get(<<"scheduler-admission">>, #{}, Opts) of
            #{ <<"peers">> := P } when is_list(P) -> P;
            _ -> []
        end,
    case [ L || #{ <<"address">> := A, <<"location">> := L } <- Peers,
            hb_util:human_id(A) =:= S ] of
        [L | _] -> L;
        [] -> undefined
    end.

replica_dir(Opts) ->
    case hb_opts:get(<<"scheduler-admission">>, #{}, Opts) of
        #{ <<"replica-dir">> := Dir } -> <<(hb_util:bin(Dir))/binary, "/asof">>;
        _ -> <<"cache-replicas/asof">>
    end.

%% A live read on the reader's own scheduler waits, briefly, for any
%% assignment stamped before the reader that is not written yet. The
%% scheduler lists the stamps it gave and has not written in a table of that
%% name (`dev_scheduler_server:assignment_time/1'). One still not claimed by
%% its writer after `?SETTLE_MS' is read past: marked `skipped' by one
%% compare-and-swap, and its writer then abandons it (`claim/1' there), so a
%% slot a read skipped is never in the schedule. One its writer has claimed
%% is waited for, and the read is `not_yet' if it is still being written.
-define(UNSETTLED, dev_scheduler_server_unsettled).
settle(_Target, _T, false) -> ok;
settle(Target, T, true) ->
    Start = erlang:monotonic_time(millisecond),
    settle(Target, T, Start + ?SETTLE_MS, Start + 2 * ?SETTLE_MS).
settle(Target, T, SkipAt, GiveUpAt) ->
    case ets:whereis(?UNSETTLED) of
        undefined -> ok;
        _ ->
            Now = erlang:monotonic_time(millisecond),
            case unsettled_below(Target, T) of
                [] -> ok;
                Stamps when Now >= SkipAt ->
                    [ skip(S) || {S, pending} <- Stamps ],
                    case [ S || {S, writing} <- unsettled_below(Target, T) ] of
                        [] -> ok;
                        _ when Now < GiveUpAt ->
                            timer:sleep(5), settle(Target, T, SkipAt, GiveUpAt);
                        _ ->
                            not_yet_error(<<"an assignment stamped before ",
                                (integer_to_binary(T))/binary, " is still being written">>)
                    end;
                _ -> timer:sleep(5), settle(Target, T, SkipAt, GiveUpAt)
            end
    end.

%% `{Stamp, Status}' of `Target''s stamps below `T' not written yet.
unsettled_below(Target, T) ->
    ets:select(?UNSETTLED,
        [{{'$1', '$2', '_', '$3'}, [{'<', '$1', T}, {'=/=', '$2', skipped}, {'=:=', '$3', Target}],
            [{{'$1', '$2'}}]}]).

skip(S) ->
    ets:select_replace(?UNSETTLED,
        [{{'$1', pending, '$2', '$3'}, [{'=:=', '$1', S}], [{{'$1', skipped, '$2', '$3'}}]}]).

%%% Tests

path_test() ->
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertEqual({P, [<<"marketinfo">>]}, path(<<"/", P/binary, "~process@1.0/now/marketinfo">>)),
    ?assertEqual({P, []}, path(<<P/binary, "~process@1.0/now">>)),
    ?assertEqual(false, path(<<"/", P/binary, "/module/body">>)),
    ?assertEqual(false, path(<<"/", P/binary, "~process@1.0/compute/x">>)),
    ?assertEqual(false, path(<<"/short~process@1.0/now/x">>)).

%% The prefix rule over a fixed schedule: stamps of a target's slots, the
%% reader's time, and whether the two share a scheduler.
fixture_source(Stamps) ->
    Tag = {fixture, make_ref()},
    #{
        tag => Tag,
        definition => fun(_) -> {ok, #{}} end,
        head => fun(_, _, _) -> length(Stamps) - 1 end,
        timestamp => fun(_, S) -> lists:nth(S + 1, Stamps) end,
        state => fun(_, N) -> {ok, #{ <<"slot">> => N }} end
    }.

prefix_test() ->
    Target = <<"t">>,
    Src = fixture_source([10, 20, 30, 40]),
    ?assertEqual(1, slot(Src, Target, 25, false)),
    ?assertEqual(1, slot(Src, Target, 30, false)),
    ?assertEqual(-1, slot(Src, Target, 10, false)),
    ?assertEqual(-1, slot(Src, Target, 5, true)),
    % Nothing stamped at or after the reader: all of it on the same
    % scheduler, not yet on another.
    ?assertEqual(3, slot(Src, Target, 50, true)),
    ?assertError({process_as_of_not_yet, _}, slot(Src, Target, 50, false)).

%% A stamp out of order ends the prefix where it stands: what follows it is
%% not read, even when stamped below the reader.
prefix_is_a_prefix_test() ->
    Src = fixture_source([10, 40, 20, 50]),
    ?assertEqual(0, slot(Src, <<"t">>, 30, false)).

not_yet_is_found_test() ->
    ?assertEqual({true, <<"w">>},
        not_yet({error, {lua, [x, {process_as_of_not_yet, <<"w">>}]}})),
    ?assertEqual(false, not_yet({error, other})).
