%%% @doc A simple scheduler scheme for AO.
%%% This device expects a message of the form:
%%%     Process: `#{ id, Scheduler: #{ Authority } }'
%%% <pre>
%%% It exposes the following keys for scheduling:
%%%     `#{ method: GET, path: <<"/info">> }' ->
%%%         Returns information about the scheduler.
%%%     `#{ method: GET, path: <<"/slot">> }' -> `slot(Base, Req, Opts)'
%%%         Returns the current slot for a process.
%%%     `#{ method: GET, path: <<"/schedule">> }' -> `get_schedule(Base, Req, Opts)'
%%%         Returns the schedule for a process in a cursor-traversable format.
%%%    ` #{ method: POST, path: <<"/schedule">> }' -> `post_schedule(Base, Req, Opts)'
%%%         Schedules a new message for a process, or starts a new scheduler
%%%         for the given message.
%%% </pre>

-module(dev_scheduler).
-specification("../../../specs/scheduler@1.0.md").
-device_libraries([lib_process, lib_scheduler_formats]).
%%% AO-Core API functions:
-export([device_info/0]).
%%% Local scheduling functions:
-export([schedule/3, router/4, direct/3]).
%%% CU-flow functions:
-export([slot/3, status/3, next/3, assigned/3, fingerprints/3, fingerprint_join/3, followers/3, quarantine/3]).
-export([start/0, checkpoint/1]).
%%% Utility functions:
-export([parse_schedulers/1]).
%%% Test helper exports:
-export([test_process/0]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

%%% The maximum number of assignments that we will query/return at a time.
-define(MAX_ASSIGNMENT_QUERY_LEN, 1000).
%%% The timeout for a lookahead worker.
-define(LOOKAHEAD_TIMEOUT, 1500).

%% @doc Helper to ensure that the environment is started.
start() ->
    % We need the rocksdb backend to run for hb_cache module to work
    application:ensure_all_started(hb),
    <<I1:32/unsigned-integer, I2:32/unsigned-integer, I3:32/unsigned-integer>>
        = crypto:strong_rand_bytes(12),
    rand:seed(exsplus, {I1, I2, I3}),
    ok.

%% @doc This device uses a default_handler to route requests to the correct
%% function.
device_info() -> 
    #{
        exports =>
            [
                <<"status">>,
                <<"next">>,
                <<"schedule">>,
                <<"slot">>,
                <<"assigned">>,
                <<"init">>,
                <<"checkpoint">>,
                <<"direct">>,
                <<"fingerprints">>,
                <<"fingerprint-join">>,
                <<"followers">>,
                <<"quarantine">>
            ],
        excludes => [committers, set, keys],
        default => fun router/4
    }.

%% @doc General utility functions that are available to other modules.
parse_schedulers(SchedLoc) when is_list(SchedLoc) ->
    lists:map(fun hb_committer:uri/1, SchedLoc);
parse_schedulers(SchedLoc) when is_binary(SchedLoc) ->
    parse_schedulers(
        binary:split(
            binary:replace(SchedLoc, <<"\"">>, <<"">>, [global]),
            <<",">>,
            [global, trim_all]
        )
    ).

%% @doc At boot the node calls this with `scheduler-fingerprint-sweep' set,
%% and every joined process owed a window gets its server and uploader
%% (`dev_scheduler_uploader:sweep/1'). A request cannot set a node option,
%% so anyone else is told nothing was started.
fingerprints(_Base, _Req, Opts) ->
    Started =
        case hb_opts:get(<<"scheduler-fingerprint-sweep">>, false, Opts) of
            true -> dev_scheduler_uploader:sweep(Opts);
            _ -> 0
        end,
    {ok, #{ <<"started">> => Started }}.

%% @doc `GET /~scheduler@1.0/followers': every process this node follows
%% (a sender scheduled by a `verified' peer, `dev_scheduler_follower'), with
%% its progress, what it waits on, and why it stopped if it did. Read only;
%% what operators need without the node's logs.
followers(_Base, _Req, Opts) ->
    {ok, #{ <<"content-type">> => <<"application/json">>,
        <<"body">> => hb_json:encode(#{ <<"followers">> => dev_scheduler_follower:status(Opts) }) }}.

%% @doc `GET /~scheduler@1.0/quarantine': every outbox entry this node
%% finished without delivering it (a target that is a process refused it for
%% good), and every slot an operator recorded lost on every tier. Nothing is
%% dropped silently; this is where it shows.
quarantine(_Base, _Req, Opts) ->
    {ok, #{ <<"content-type">> => <<"application/json">>,
        <<"body">> => hb_json:encode(lib_process_delivery:quarantined(Opts)) }}.

%% @doc The deliverer calls this with `scheduler-fingerprint-join' set to a
%% process this node schedules whose outbox is posted to another node's
%% scheduler: that node verifies the push against the sender's archived
%% schedule, so the sender joins the fingerprinted set (once), the join is
%% flushed, and its server's uploader is woken. A request cannot set a node
%% option, so nobody else can make this node pay to archive a process.
fingerprint_join(_Base, _Req, Opts) ->
    case hb_opts:get(<<"scheduler-fingerprint-join">>, undefined, Opts) of
        ProcID when ?IS_ID(ProcID) ->
            Publishes = hb_opts:get(scheduler_publish_remote, true, Opts) =/= false,
            Joined =
                case Publishes andalso dev_scheduler_uploader:mode(ProcID, Opts) =:= none of
                    true ->
                        ok = dev_scheduler_uploader:mark(ProcID, Opts),
                        ok = dev_scheduler_cache:flush(Opts),
                        _ = dev_scheduler_uploader:wake(ProcID, Opts),
                        true;
                    false -> false
                end,
            % The push waits on the sender's next window: ask its uploader to
            % post it soon rather than at the fingerprint latency.
            Publishes andalso flush_soon(ProcID, Opts),
            {ok, #{ <<"joined">> => Joined }};
        _ -> {ok, #{ <<"joined">> => false }}
    end.

flush_soon(ProcID, Opts) ->
    Within = hb_util:int(hb_opts:get(<<"scheduler-fingerprint-push-flush-ms">>, 5000, Opts)),
    case dev_scheduler_registry:find(ProcID, false, Opts) of
        Pid when is_pid(Pid) -> Pid ! {fingerprint_flush, Within}, true;
        _ -> false
    end.

%% @doc The default handler for the scheduler device.
-spec router(binary(), #{ _ => _ }, #{ _ => _ }, #{ _ => _ }) ->
    {ok, #{ _ => _ }} | {error, _}.
router(_, Base, Req, Opts) ->
    ?event({scheduler_router_called, {req, Req}, {opts, Opts}}),
    schedule(Base, Req, Opts).

%% @doc Load the schedule for a process into the cache, then return the next
%% assignment. Assumes that Base is a `dev_process' or similar message, having
%% a `Current-Slot' key. It stores a local cache of the schedule in the
%% `priv/To-Process' key.
-spec next(#{ 'at-slot' := integer(), _ => _ }, #{ _ => _ }, #{ _ => _ }) ->
    {ok, #{ body := #{ _ => _ }, state := #{ _ => _ }, _ => _ }} | {error, _}.
next(Base, Req, Opts) ->
    ?event(debug_next, {scheduler_next_called, {base, Base}, {req, Req}}),
    ?event(next, started_next),
    ?event(next_profiling, started_next),
    Schedule = message_cached_assignments(Base, Opts),
    LastProcessed =
        hb_util:int(
            lib_process:get_key(
                <<"at-slot">>,
                Base,
                Opts#{ <<"hashpath">> => ignore }
            )
        ),
    ?event(next_profiling, got_last_processed),
    ?event(debug_next, {in_message_cache, {schedule, Schedule}}),
    ?event(next, {last_processed, LastProcessed, {message_cache, length(Schedule)}}),
    % Get the assignments from the message cache, local cache, or fetch from
    % the SU. Returns an ordered list of assignments.
    NextAssignment =
        find_next_assignment(
            Base,
            Req,
            Schedule,
            LastProcessed,
            Opts
        ),
    ?event(next_profiling, got_assignments),
    case NextAssignment of
        {error, Reason} ->
            ?event(next_profiling, got_no_assignments),
            {error, Reason};
        {ok, [], _} ->
            {error, #{
                <<"status">> => 404,
                <<"reason">> =>
                    <<"Requested slot not yet available in schedule.">>
            }
        };
        {ok, Assignments, Lookahead} ->
            ?event(next_profiling, got_assignments),
            validate_next_slot(Base, Assignments, Lookahead, LastProcessed, Opts)
    end.

%% @doc Validate the `next` slot generated by `find_next_assignment`.
validate_next_slot(Base, [NextAssignment|Assignments], Lookahead, Last, Opts) ->
    % Paranoia: Get the slot of the next assignment, to ensure that it is the
    % last processed slot + 1.
    NextAssignmentSlot =
        try hb_util:int(
            hb_ao:get(
                <<"slot">>,
                NextAssignment,
                Opts#{ <<"hashpath">> => ignore }
            )
        )
        catch
            error:badarg -> slot_not_processable
        end,
    ?event(next_profiling, found_next_assignment_slot),
    ?event(debug_next, {norm_assignments, Assignments}),
    ?event(next, {assignments_to_cache, length(Assignments)}),
    % Remove assignments that are below the last processed slot.
    ?event(debug_next,
        {calculating_next_from_assignments,
            {last_processed, Last},
            {next_slot_from_assignment, NextAssignmentSlot},
            {assignments_received, length(Assignments)}
        }),
    ExpectedSlot = Last + 1,
    case NextAssignmentSlot of
        ExpectedSlot ->
            ?event(next_profiling, setting_cache),
            ?event(next, {setting_cache, {assignments, length(Assignments)}}),
            NextState =
                case hb_util:atom(hb_opts:get(scheduler_in_memory_cache, true, Opts)) of
                    true ->
                        hb_private:set(
                            Base,
                            #{ <<"scheduler@1.0">> => #{
                                <<"assignments">> => Assignments,
                                <<"lookahead-worker">> => Lookahead
                            }},
                            Opts
                        );
                    false ->
                        hb_private:set(
                            Base,
                            #{ <<"scheduler@1.0">> => #{
                                <<"lookahead-worker">> => Lookahead
                            }},
                            Opts
                        )
                end,
            ?event(debug_next,
                {next_returning,
                    {slot, NextAssignmentSlot},
                    {message, NextAssignment}
                }
            ),
            ?event(next, {next_returning, {slot, NextAssignmentSlot}}),
			?event(next_profiling, returning),
            {ok, #{ <<"body">> => NextAssignment, <<"state">> => NextState }};
        slot_not_processable ->
            {error,
                #{
                    <<"status">> => 500,
                    <<"reason">> =>
                        <<"Unprocessable slot value received in assignment.">>
                }
            };
        UnexpectedSlot ->
            {error,
                #{
                    <<"status">> => 404,
                    <<"reason">> =>
                        <<"Received assignment slot does not match expected slot.">>,
                    <<"unexpected-slot">> => UnexpectedSlot,
                    <<"expected-slot">> => ExpectedSlot
                }
            }
    end.

%% @doc Get the assignments for a process from the message cache, local cache,
%% or the inbox (thanks to a lookahead-worker).
find_next_assignment(_Base, _Req, Schedule = [_Next|_], _LastSlot, _Opts) ->
    {ok, Schedule, undefined};
find_next_assignment(Base, Req, _Schedule, LastSlot, Opts) ->
    ProcID = lib_process:process_id(Base, Req, Opts),
    LocalCacheRes =
        case hb_util:atom(hb_opts:get(scheduler_ignore_local_cache, false, Opts)) of
            true -> not_found;
            false ->
                check_lookahead_and_local_cache(Base, ProcID, LastSlot + 1, Opts)
        end,
    case LocalCacheRes of
        {ok, Worker, Assignment} ->
            ?event(debug_next,
                {in_cache,
                    {slot, LastSlot + 1},
                    {assignment, Assignment}
                }
            ),
            ?event(next_profiling, read_assignment),
            {ok, [Assignment], Worker};
        not_found ->
            {ok, RecvdAssignments} =
                hb_ao:resolve(
                    Base,
                    #{
                        <<"method">> => <<"GET">>,
                        <<"path">> => <<"schedule/assignments">>,
                        <<"from">> => LastSlot
                    },
                    Opts#{ <<"scheduler-follow-redirects">> => true }
                ),
            % Convert the assignments to an ordered list of messages,
            % after removing all keys before the last processed slot.
            {
                ok,
                hb_util:message_to_ordered_list(
                    maps:filter(
                        fun(<<"priv">>, _) -> false;
                            (<<"commitments">>, _) -> false;
                            (Slot, _) -> hb_util:int(Slot) > LastSlot
                        end,
                        RecvdAssignments
                    )
                ),
                undefined
            }
    end.

%% @doc Non-device exported helper to get the cached assignments held in a
%% process.
message_cached_assignments(Msg, Opts) ->
    hb_private:get(
        <<"scheduler@1.0/assignments">>,
        Msg,
        [],
        Opts
    ).

%% @doc Spawn a new Erlang process to fetch the next assignments from the local
%% cache, if we have them available.
spawn_lookahead_worker(ProcID, Slot, Opts) ->
    Caller = self(),
    spawn(
        fun() ->
            ?event(next_lookahead,
                {looking_ahead,
                    {proc_id, ProcID},
                    {slot, Slot},
                    {caller, Caller}
                }
            ),
            case dev_scheduler_cache:read_durable(ProcID, Slot, Opts) of
                {ok, Assignment} ->
                    LoadedAssignment = hb_cache:ensure_all_loaded(Assignment, Opts),
                    Caller ! {assignment, ProcID, Slot, LoadedAssignment};
                not_found ->
                    fail
            end
        end
    ).

%% @doc Check if we have a result from a lookahead worker or from our local
%% cache. If we have a result in the local cache, we may also start a new
%% lookahead worker to fetch the next assignments if we have them locally, 
%% ahead of time. This can be enabled/disabled with the `scheduler_lookahead'
%% option.
check_lookahead_and_local_cache(Base, ProcID, TargetSlot, Opts) when is_map(Base) ->
    case hb_private:get(<<"scheduler@1.0/lookahead-worker">>, Base, Opts) of
        not_found ->
            check_lookahead_and_local_cache(undefined, ProcID, TargetSlot, Opts);
        LookaheadWorker ->
            check_lookahead_and_local_cache(LookaheadWorker, ProcID, TargetSlot, Opts)
    end;
check_lookahead_and_local_cache(Worker, ProcID, TargetSlot, Opts) when is_pid(Worker) ->
    receive
        {assignment, ProcID, OldSlot, _Assignment} when OldSlot < TargetSlot ->
            % The lookahead worker has found an assignment for a slot that is
            % before the target slot. We remove it from the cache and continue
            % searching.
            ?event(next_lookahead,
                {received_expired_assignment,
                    {slot, OldSlot},
                    {target_slot, TargetSlot}
                }
            ),
            check_lookahead_and_local_cache(Worker, ProcID, TargetSlot, Opts);
        {assignment, ProcID, TargetSlot, Assignment} ->
            % The lookahead worker has found an assignment for the target slot.
            % We return the assignment and stop searching. We will start a new
            % lookahead worker to fetch the next slot in the background again.
            NewWorker = spawn_lookahead_worker(ProcID, TargetSlot + 1, Opts),
            ?event(next_lookahead,
                {lookahead_worker_succeeded, {slot, TargetSlot}}
            ),
            {ok, NewWorker, Assignment}
    after ?LOOKAHEAD_TIMEOUT ->
        ?event(next_lookahead, {lookahead_read_timeout, {slot, TargetSlot}}),
        erlang:exit(Worker, timeout),
        check_lookahead_and_local_cache(undefined, ProcID, TargetSlot, Opts)
    end;
check_lookahead_and_local_cache(undefined, ProcID, TargetSlot, Opts) ->
    % The lookahead worker has not found an assignment for the target
    % slot yet, so we check our local cache.
    ?event(next_lookahead, {reading_local_cache, {slot, TargetSlot}}),
    case dev_scheduler_cache:read_durable(ProcID, TargetSlot, Opts) of
        not_found -> not_found;
        {ok, Assignment} ->
            % We have an assignment in our local cache, so we return it.
            % Depending on the `scheduler_lookahead' option, we may also
            % start a new lookahead worker to fetch the next assignments
            % if we have them locally, ahead of time.
            Worker =
                case hb_opts:get(scheduler_lookahead, true, Opts) of
                    false -> undefined;
                    true ->
                        % We found the assignment in our local cache, so
                        % optionally spawn a new Erlang process to fetch
                        % the next assignments if we have them locally, 
                        % ahead of time.
                        spawn_lookahead_worker(ProcID, TargetSlot + 1, Opts)
                end,
            {ok, Worker, hb_cache:ensure_all_loaded(Assignment, Opts)}
    end.

%% @doc Returns information about the entire scheduler.
-spec status(#{ _ => _ }, #{ _ => _ }, #{ _ => _ }) ->
    {ok,
        #{
            address := binary(),
            processes := [binary()],
            'cache-control' := binary(),
            _ => _
        }
    }.
status(_M1, _M2, _Opts) ->
    ?event(getting_scheduler_status),
    Wallet = dev_scheduler_registry:get_wallet(),
    {ok,
        #{
            <<"address">> => hb_util:human_id(ar_wallet:to_address(Wallet)),
            <<"processes">> =>
                lists:map(
                    fun hb_util:id/1,
                    dev_scheduler_registry:get_processes()
                ),
            <<"cache-control">> => <<"no-store">>
        }
    }.

%% @doc A router for choosing between getting the existing schedule, or
%% scheduling a new message.
-spec schedule(
    #{ _ => _ },
    #{
        method => binary(),
        from => integer(),
        to => integer(),
        accept => binary(),
        _ => _
    },
    #{ _ => _ }
) -> {ok, #{ _ => _ } | binary()} | {error, _}.
schedule(Base, Req, Opts) ->
    ?event({resolving_schedule_request, {req, Req}, {state_msg, Base}}),
    case hb_util:key_to_atom(hb_ao:get(<<"method">>, Req, <<"GET">>, Opts)) of
        post -> post_schedule(Base, Req, Opts);
        get -> get_schedule(Base, Req, Opts)
    end.

%% @doc Schedule a message that HTTP ingress has just decoded and verified
%% (`hb_http_server'), on this node's running server for the process the
%% request's path names, without resolving `process@1.0' around it. `ProcID'
%% is that process; `Req' is the verified request; `Opts' carry
%% `schedule_verified_by_ingress', which only the node sets, never a request. The
%% scheduling is `post_local_schedule/5''s: the same admission, policy and
%% server, the message verified once, at ingress. Anything else -- no local
%% server running (it would need the definition to start one), a hint, a
%% message whose type is not `Message' or whose target is not `ProcID' --
%% is `{ok, miss}', and the request is resolved the generic way.
direct(ProcID, Req, Opts) ->
    case is_binary(ProcID) andalso ?IS_ID(ProcID) andalso
            dev_scheduler_registry:find(ProcID, false, Opts) of
        PID when is_pid(PID) ->
            ToSched = hb_cache:ensure_all_loaded(find_message_to_schedule(#{}, Req, Opts), Opts),
            Type = hb_maps:get(<<"type">>, ToSched, not_found, Opts),
            Target = hb_maps:get(<<"target">>, ToSched, not_found, Opts),
            case Type == <<"Message">> andalso is_binary(Target) andalso
                    ?IS_ID(Target) andalso hb_util:human_id(Target) == ProcID of
                false -> {ok, miss};
                true ->
                    case hb_message:with_only_committed(ToSched, Opts) of
                        {ok, OnlyCommitted} ->
                            % Only HTTP ingress calls this: the hook sees an
                            % `http' source and the caller's IP
                            % (`schedule_source/2').
                            SchedReq = hb_private:set(Req, <<"http-request">>, Req, Opts),
                            post_local_schedule(ProcID, PID, OnlyCommitted, SchedReq, Opts);
                        {error, _} -> {ok, miss}
                    end
            end;
        _ -> {ok, miss}
    end.

%% A node whose disk budget is at its hard mark (`hb_store_budget') refuses a
%% new message with a 503 and `retry-after', before anything is written: a
%% sender waits for room instead of the store filling. Reads go on.
disk_room() ->
    case hb_store_budget:at_least(hard) of
        false -> ok;
        true ->
            {error, #{
                <<"status">> => 503,
                <<"retry-after">> => 30,
                <<"body">> => <<"This node's storage is at its limit. Retry later.">>
            }}
    end.

%% @doc Schedules a new message on the SU. Searches Base for the appropriate ID,
%% then uses the wallet address of the scheduler to determine if the message is
%% for this scheduler. If so, it schedules the message and returns the assignment.
post_schedule(Base, Req, Opts) ->
    ?event(scheduling_message),
    % Find the target message to schedule:
    RawToSched = find_message_to_schedule(Base, Req, Opts),
    % If the message can not be properly loaded, this will throw an error
    % before scheduling the message.    
    try hb_cache:ensure_all_loaded(RawToSched, Opts) of
        ToSched ->
            do_post_schedule(Base, Req, ToSched, Opts)
    catch
        error:{necessary_message_not_found, _, _} ->
            {error,
                #{
                    <<"status">> => 404,
                    <<"body">> => <<"Cannot fully load message to schedule.">>
                }
            }
    end.

do_post_schedule(Base, Req, ToSched, Opts) ->
    ?event({to_sched, ToSched}),
    % Find the ProcessID of the target message:
    % - If it is a Process, use the ID of the message.
    % - If not, use the target as the ProcessID.
    ProcID = find_target_id(Base, Req, ToSched, Opts),
    ?event({proc_id, ProcID}),
    % Filter all unsigned keys from the source message.
    case hb_message:with_only_committed(ToSched, Opts) of
        {ok, OnlyCommitted} ->
            ?event(
                {post_schedule,
                    {schedule_id, ProcID},
                    {message, ToSched}
                }
            ),
            % Find the relevant scheduler server for the given process and
            % message, start a new one if necessary, or return a redirect to the
            % correct remote scheduler.
            case find_server(ProcID, Base, ToSched, Opts) of
                {local, PID} ->
                    ?event({scheduling_locally, {proc_id, ProcID}, {pid, PID}}),
                    post_local_schedule(ProcID, PID, OnlyCommitted, Req, Opts);
                {redirect, Redirect} ->
                    ?event({process_is_remote, {redirect, Redirect}}),
                    case hb_opts:get(scheduler_follow_redirects, true, Opts) of
                        true ->
                            ?event({proxying_to_remote_scheduler,
                                {redirect, Redirect},
                                {msg, OnlyCommitted}
                            }),
                            case departure(ProcID, OnlyCommitted, Req, Opts) of
                                true ->
                                    post_remote_schedule(
                                        ProcID,
                                        Redirect,
                                        OnlyCommitted,
                                        Opts
                                    );
                                redirect -> {ok, Redirect};
                                {error, Refusal} -> {error, Refusal}
                            end;
                        false -> {ok, Redirect}
                    end;
                {error, Error} ->
                    ?event({error_finding_scheduler, {error, Error}}),
                    {error, Error}
            end;
        {error, Err} ->
            {error,
                #{
                    <<"status">> => 400,
                    <<"body">> => <<"Message invalid: ",
                        "Committed components cannot be validated.">>,
                    <<"reason">> => Err
                }
            }
    end.

%% @doc Post schedule the message. `Req' by this point has been refined to only
%% committed keys, and to only include the `target' message that is to be
%% scheduled. `SchedReq' is the scheduling request it arrived in, which says
%% where it came from (`schedule_source/2'). A verified message passes the
%% node's `on/schedule' hook before anything is assigned or written.
post_local_schedule(ProcID, PID, Req, SchedReq, Opts) ->
    % Should we verify the message again before scheduling?
    Verified =
        case maps:get(schedule_verified_by_ingress, Opts, false) == true orelse
                hb_opts:get(verify_assignments, true, Opts) of
            % HTTP ingress verified this request a moment ago (`direct/3'):
            % an atom key, which no configuration file or request can set.
            true when map_get(schedule_verified_by_ingress, Opts) =:= true ->
                noted_signers(length(hb_message:signers(Req, Opts)) > 0, Req, Opts);
            true ->
                ?event(debug_scheduler_verify,
                    {verifying_message_before_scheduling, Req}
                ),
                Res = length(hb_message:signers(Req, Opts)) > 0
                    andalso hb_message:verify(Req, signers, Opts),
                ?event(debug_scheduler_verify, {verified, Res}),
                noted_signers(Res, Req, Opts);
            accept_unsigned ->
                ?event(
                    debug_scheduler_verify,
                    {accepting_unsigned_message_before_scheduling, Req}
                ),
                hb_message:verify(Req, signers, Opts);
            false -> true
        end,
    ?event({verified, Verified}),
    % Handle scheduling of the message if the message is valid. A node whose
    % disk is at its budget's hard mark takes no new message (`disk_room/0');
    % a denied process is refused before anything else; a message that claims a
    % process origin (`from-process') is admitted or refused here, never
    % assigned bare (`dev_scheduler_admission'); then the node's policy says
    % whether it schedules the process at all (`dev_scheduler_policy'); last,
    % the node's `on/schedule' hook may refuse it (`schedule_hook/4').
    case {Verified, hb_ao:get(<<"type">>, Req, Opts)} of
        {false, _} ->
            {error,
                #{
                    <<"status">> => 400,
                    <<"body">> => <<"Message is not valid.">>,
                    <<"reason">> => <<"Given message is invalid.">>
                }
            };
        {true, Type} ->
            maybe
                ok ?= disk_room(),
                ok ?= dev_scheduler_policy:deny(ProcID, Opts),
                {ok, Admitted} ?= dev_scheduler_admission:admit(ProcID, Req, Opts),
                ok ?= dev_scheduler_policy:admit(ProcID, Type, Admitted, Opts),
                true ?= schedule_hook(ProcID, Req, SchedReq, Opts),
                schedule_valid(ProcID, PID, Type, Admitted, Opts)
            end
    end.

%% A message whose signatures verified names keys, none of which is a process
%% (`hb_signers'): remembered, so a delivery to one needs no lookup.
noted_signers(true, Req, Opts) ->
    hb_signers:note(Req, Opts),
    true;
noted_signers(Verified, _Req, _Opts) -> Verified.

%% @doc Schedule a message that verified and was admitted.
schedule_valid(ProcID, PID, Type, Req, Opts) ->
    case Type of
        <<"Process">> ->
            % A definition belongs with its assignments, in the scheduler's
            % store (the node's store when none is set).
            {ok, _} = dev_scheduler_cache:write_spawn(Req, Opts),
            ok = dev_scheduler_cache:flush(Opts),
            Upload =
                hb_opts:get(scheduler_publish_remote, true, Opts) =/= false
                    andalso dev_scheduler_uploader:allowed(ProcID, Opts),
            case Upload of
                false -> ok;
                true ->
                    spawn(
                        fun() ->
                            {ok, Results} = hb_client_remote:upload(Req, Opts),
                            ?event(
                                {uploaded_process,
                                    {proc_id, ProcID},
                                    {results, Results}
                                }
                            )
                        end
                    )
            end,
            ?event(
                {registering_new_process,
                    {proc_id, ProcID},
                    {pid, PID},
                    {is_alive, is_process_alive(PID)}
                }
            ),
            scheduled(dev_scheduler_server:schedule(PID, Req));
        _ ->
            ?event(
                {scheduling_message,
                    {proc_id, ProcID},
                    {pid, PID},
                    {is_alive, is_process_alive(PID)}
                }
            ),
            % If Request is not a process, use the ID of Base as the PID
            scheduled(dev_scheduler_server:schedule(PID, Req))
    end.

%% @doc Run the node's `on/schedule' hook on a message about to be assigned
%% (`lib_process:schedule_hook/4'). Returns `true' to go on, or
%% `{error, Refusal}'.
schedule_hook(ProcID, Msg, SchedReq, Opts) ->
    lib_process:schedule_hook(ProcID, Msg, schedule_source(SchedReq, Opts), Opts).

%% @doc An outbox delivery for a process another node schedules, with gas
%% chains on (`gas_chain_mode'), is never proxied: it is sent back (307), so
%% that its deliverer signs into it the gas its chain forwards to that node
%% (`lib_gas_chain:stamp/4') and posts it there itself, the node's
%% `on/schedule' hook drawing exactly that as it leaves
%% (`lib_process_delivery:post_signed/5'). With chains off it is proxied and
%% passes the hook here, marked `remote'. Anything else proxied is the remote
%% scheduler's to charge.
departure(ProcID, Msg, SchedReq, Opts) ->
    case {schedule_source(SchedReq, Opts), hb_opts:get(gas_chain_mode, <<"off">>, Opts)} of
        {#{ <<"source">> := <<"delivery">> }, Mode} when Mode =/= off, Mode =/= <<"off">> -> redirect;
        {Source = #{ <<"source">> := <<"delivery">> }, _} ->
            lib_process:schedule_hook(ProcID, Msg, Source#{ <<"remote">> => true }, Opts);
        _ -> true
    end.

%% @doc Where a message to schedule came from, as the node's own code paths
%% mark the scheduling request in its private keys, which no client can set
%% (the HTTP server drops the private keys of what it is sent): `http' when
%% the request was parsed from an HTTP request (`hb_http_server' sets
%% `priv/http-request'; the hook is given the client's address as `priv/ip'
%% and the scheduling request itself as `priv/request'); `delivery' when this node's deliverer posts a process's outbox
%% message (`lib_process_delivery'), with the sending process it stamped and
%% signed as `from-process'; `local' for anything else this node schedules
%% itself, such as its own node processes. An HTTP request is `http' whatever
%% else its private keys say.
schedule_source(SchedReq, Opts) ->
    case hb_private:get(<<"http-request">>, SchedReq, not_found, Opts) of
        not_found ->
            case hb_private:get(<<"schedule-source">>, SchedReq, not_found, Opts) of
                <<"delivery">> ->
                    case hb_private:get(<<"from-process">>, SchedReq, not_found, Opts) of
                        not_found -> #{ <<"source">> => <<"delivery">> };
                        From ->
                            #{ <<"source">> => <<"delivery">>, <<"from-process">> => From }
                    end;
                _ -> #{ <<"source">> => <<"local">> }
            end;
        HTTPReq ->
            IP =
                case hb_private:get(<<"ip">>, SchedReq, not_found, Opts) of
                    not_found -> hb_private:get(<<"ip">>, HTTPReq, not_found, Opts);
                    Found -> Found
                end,
            Priv =
                case IP of
                    IP when is_binary(IP) -> #{ <<"request">> => SchedReq, <<"ip">> => IP };
                    _ -> #{ <<"request">> => SchedReq }
                end,
            #{ <<"source">> => <<"http">>, <<"priv">> => Priv }
    end.

%% @doc A refusal from the scheduling server (a message it has already
%% assigned) is the request's error; anything else is the assignment.
scheduled({error, Error}) -> {error, Error};
scheduled(Assignment) -> {ok, Assignment}.

%% @doc Locate the correct scheduling server for a given process.
find_server(ProcID, Base, Opts) ->
    find_server(ProcID, Base, undefined, Opts).
find_server(ProcID, Base, ToSched, Opts) ->
    case get_hint(ProcID, Opts) of
        {ok, Hint} ->
            ?event({found_hint_in_proc_id, Hint}),
            generate_redirect(ProcID, Hint, Opts);
        not_found ->
            ?event({no_hint_in_proc_id, ProcID}),
            case dev_scheduler_registry:find(ProcID, false, Opts) of
                PID when is_pid(PID) ->
                    ?event({found_pid_in_local_registry, PID}),
                    {local, PID};
                not_found ->
                    ?event({no_pid_in_local_registry, ProcID}),
                    Proc = find_process_message(ProcID, Base, ToSched, Opts),
                    ?event({found_process, {process, Proc}, {base, Base}}),
                    % Only the process gives its scheduler. A process that
                    % is itself scheduled is `Proc' here.
                    SchedLoc =
                        hb_ao:get_first(
                            [
                                {Proc, <<"scheduler">>},
                                {Proc, <<"scheduler-location">>}
                            ],
                            not_found,
                            Opts#{ <<"hashpath">> => ignore }
                        ),
                    ?event({sched_loc, SchedLoc}),
                    case SchedLoc of
                        not_found ->
                            {error, <<"No scheduler information provided.">>};
                        _ ->
                            ?event(
                                {confirming_if_scheduler_is_local,
                                    {addr, SchedLoc}
                                }
                            ),
                            ParsedLoc = parse_schedulers(SchedLoc),
                            case is_local_scheduler(ProcID, Proc, ParsedLoc, Opts) of
                                {ok, PID} ->
                                    % We are the scheduler. Start the server if
                                    % it has not already been started, with the
                                    % given options.
                                    {local, PID};
                                false ->
                                    % We are not the scheduler. Find it and
                                    % return a redirect.
                                    find_remote_scheduler(
                                        ProcID,
                                        ParsedLoc,
                                        hb_maps:get(
                                            <<"variant">>, Proc, <<"ao.N.1">>, Opts
                                        ),
                                        Opts
                                    )
                            end
                    end
            end
    end.

%% @doc Find the process message for a given process ID and base message, with
%% only the keys that the process commits: a request can carry the process
%% with keys of its own beside them.
find_process_message(ProcID, Base, ToSched, Opts) ->
    {ok, Process} =
        hb_message:with_only_committed(
            find_carried_process(ProcID, Base, ToSched, Opts),
            Opts
        ),
    Process.

find_carried_process(ProcID, Base, ToSched, Opts) ->
    % Find the process from the message.
    MaybeProcessMsg =
        hb_ao:get(
            <<"process">>,
            Base,
            not_found,
            Opts#{ <<"hashpath">> => ignore }
        ),
    case MaybeProcessMsg of
        not_found ->
            ToSchedIsProc =
                (ToSched =/= undefined)
                andalso (hb_message:id(ToSched, all) == ProcID),
            case ToSchedIsProc of
                true -> ToSched;
                false ->
                    ?event(
                        {reading_cache,
                            {proc_id, ProcID},
                            {store, hb_opts:get(store, Opts)}
                        }
                    ),
                    case hb_message:id(Base, all) of
                        ProcID -> Base;
                        _ ->
                            case hb_cache:read(ProcID, Opts) of
                                {ok, P} -> P;
                                not_found ->
                                    throw({
                                        process_not_available,
                                        ProcID
                                    })
                            end
                    end
            end;
        P ->
            case hb_message:id(P, all, Opts) of
                ProcID -> P;
                _ -> throw({process_not_available, ProcID})
            end
    end.

%% @doc Determine if a scheduler is local. If so, return the PID and options.
%% We start the local server if we _can_ be the scheduler and it does not already
%% exist.
is_local_scheduler(_, _, [], _Opts) -> false;
is_local_scheduler(ProcID, ProcMsg, [Scheduler | Rest], Opts) ->
    case is_local_scheduler(ProcID, ProcMsg, Scheduler, Opts) of
        {ok, PID} -> {ok, PID};
        false -> is_local_scheduler(ProcID, ProcMsg, Rest, Opts)
    end;
is_local_scheduler(ProcID, ProcMsg, Scheduler, Opts) ->
    case hb_opts:as(Scheduler, Opts) of
        {ok, _} ->
            {
                ok,
                dev_scheduler_registry:find(ProcID, ProcMsg, Opts)
            };
        {error, _} -> false
    end.

%% @doc If a hint is present in the string, return it. Else, return not_found.
get_hint(Str, Opts) when is_binary(Str) ->
    case hb_opts:get(scheduler_follow_hints, true, Opts) of
        true ->
            case binary:split(Str, <<"?">>, [global]) of
                [_, QS] ->
                    QueryMap = hb_maps:from_list(uri_string:dissect_query(QS)),
                    case hb_maps:get(<<"hint">>, QueryMap, not_found, Opts) of
                        not_found -> not_found;
                        Hint -> {ok, Hint}
                    end;
                _ -> not_found
            end;
        false -> not_found
    end;
get_hint(_Str, _Opts) -> not_found.

%% @doc Generate a redirect message to a scheduler.
generate_redirect(ProcID, SchedulerLocation, Opts) ->
    Variant = hb_ao:get(<<"variant">>, SchedulerLocation, <<"ao.N.1">>, Opts),
    ?event({generating_redirect, {proc_id, ProcID}, {variant, Variant}}),
    RedirectLocation =
        case is_binary(SchedulerLocation) of
            true -> SchedulerLocation;
            false ->
                hb_ao:get_first(
                    [
                        {SchedulerLocation, <<"url">>},
                        {SchedulerLocation, <<"location">>}
                    ],
                    <<"/">>,
                    Opts
                )
        end,
    {redirect,
        #{
            <<"status">> => 307,
            <<"location">> => RedirectLocation,
            <<"body">> =>
                <<"Redirecting to scheduler: ", RedirectLocation/binary>>,
            <<"variant">> => Variant
        }
    }.

%% @doc Take a process ID or target with a potential hint and return just the
%% process ID.
without_hint(Target) when ?IS_ID(Target) ->
    hb_util:human_id(Target);
without_hint(Target) ->
    case binary:split(Target, [<<"?">>, <<"&">>], [global]) of
        [ProcID] when ?IS_ID(ProcID) -> hb_util:human_id(ProcID);
        _ -> throw({invalid_operation_target, Target})
    end.

%% @doc Check that the ID part of a target is a process ID and return the
%% target, including any hint, for the server lookup.
validate_target(Target) when ?IS_ID(Target) ->
    hb_util:human_id(Target);
validate_target(Target) ->
    case binary:split(Target, <<"?">>) of
        [ProcID, _Hint] when ?IS_ID(ProcID) -> Target;
        _ -> throw({invalid_operation_target, Target})
    end.

%% @doc Use the SchedulerLocation to find the remote path and return a redirect.
%% If there are multiple locations, try each one in turn until we find the first
%% that matches.
find_remote_scheduler(_ProcID, [], _Variant, _Opts) -> {error, not_found};
find_remote_scheduler(ProcID, [Scheduler | Rest], Variant, Opts) ->
    case find_remote_scheduler(ProcID, Scheduler, Variant, Opts) of
        {error, _} when Rest =/= [] ->
            find_remote_scheduler(ProcID, Rest, Variant, Opts);
        Other ->
            Other
    end;
find_remote_scheduler(ProcID, Scheduler, Variant, Opts) ->
    % Parse the scheduler location to see if it has a hint. If there is a hint,
    % we will use it to construct a redirect message.
    case get_hint(Scheduler, Opts) of
        {ok, Hint} ->
            % We have a hint. Construct a redirect message.
            generate_redirect(ProcID, Hint, Opts);
        not_found ->
            case hb_ao:resolve(
                #{ <<"device">> => <<"location@1.0">> },
                #{ <<"path">> => Scheduler, <<"variant">> => Variant },
                Opts
            ) of
                {ok, SchedMsg} ->
                    % We have a cached scheduler location. Use it to construct a
                    % redirect message.
                    generate_redirect(ProcID, SchedMsg, Opts);
                {error, Error} ->
                    ?event({failed_to_find_scheduler_location, {error, Error}}),
                    {error, Error}
            end
    end.

%% @doc The slot of a process (`target') whose assignment carries message
%% `id', from this node's scheduler index (`dev_scheduler_cache:find_assigned/4':
%% the index row, checked against the assignment, up to the newest durable
%% slot). A read: nothing is assigned. 404 when no assignment here carries it,
%% which is every ID on a node that does not schedule the process.
assigned(M1, M2, Opts) ->
    ProcID = find_target_id(M1, M2, Opts),
    case hb_maps:get(<<"id">>, M2, not_found, Opts) of
        ID when is_binary(ID) ->
            case dev_scheduler_cache:find_assigned(
                    ProcID, [ID], dev_scheduler_cache:durable(ProcID), Opts) of
                {ok, Slot, _} -> {ok, Slot};
                _ ->
                    {error, #{ <<"status">> => 404,
                        <<"body">> => <<"No assignment here carries that message ID.">> }}
            end;
        _ -> {error, #{ <<"status">> => 400, <<"body">> => <<"`id' is required.">> }}
    end.

%% @doc Returns information about the current slot for a process.
-spec slot(#{ _ => _ }, #{ _ => _ }, #{ _ => _ }) ->
    {ok, #{ _ => _ }} | {error, _}.
slot(M1, M2, Opts) ->
    ?event({getting_current_slot, {msg, M1}}),
    ProcID = find_target_id(M1, M2, Opts),
    case find_server(ProcID, M1, Opts) of
        {local, PID} ->
            ?event({getting_current_slot, {proc_id, ProcID}}),
            {Timestamp, Height, Hash} = ar_timestamp:get(),
            #{ current := Assigned, wallets := Wallets } =
                dev_scheduler_server:info(PID),
            % The newest slot that is durable, not the newest assigned.
            CurrentSlot = min(Assigned, dev_scheduler_cache:durable(ProcID)),
            {ok, #{
                <<"process">> => ProcID,
                <<"current">> => CurrentSlot,
                <<"timestamp">> => Timestamp,
                <<"block-height">> => Height,
                <<"block-hash">> => Hash,
                <<"cache-control">> => <<"no-store">>,
                <<"addresses">> => lists:map(fun hb:address/1, Wallets)
            }};
        {redirect, Redirect} ->
            case hb_opts:get(scheduler_follow_redirects, true, Opts) of
                false -> {ok, Redirect};
                true -> remote_slot(ProcID, Redirect, Opts)
            end;
        {error, Error} ->
            % No scheduler can be found: refuse cleanly, as schedule does.
            ?event({error_finding_scheduler, {error, Error}}),
            {error, Error}
    end.

%% @doc Get the current slot from a remote scheduler.
remote_slot(ProcID, Redirect, Opts) ->
    ?event({getting_remote_slot, {proc_id, ProcID}, {redirect, {explicit, Redirect}}}),
    Node = node_from_redirect(Redirect, Opts),
    ?event({getting_slot_from_node, {string, Node}}),
    remote_slot(
        hb_ao:get(<<"variant">>, Redirect, <<"ao.N.1">>, Opts),
        ProcID,
        Node,
        Opts#{ <<"http-client-validate-accessible">> => true }
    ).

%% @doc Get the current slot from a remote scheduler, based on the variant of
%% the process's scheduler.
remote_slot(<<"ao.N.1">>, ProcID, Node, Opts) ->
    % The process is running on a mainnet AO-Core scheduler, so we can just
    % use the `/slot' endpoint to get the current slot.
    ?event({getting_slot_from_ao_core_remote,
        {path, {string, <<"/", ProcID/binary, "/slot">>}}}),
    hb_http:get(Node, <<ProcID/binary, "/slot">>, Opts);
remote_slot(<<"ao.TN.1">>, ProcID, Node, Opts) ->
    % The process is running on a testnet AO-Core scheduler, so we need to use
    % `/processes/procID/latest' to get the current slot.
    Path = << ProcID/binary, "/latest?process-id=", ProcID/binary>>,
    ?event({getting_slot_from_ao_core_remote, {path, {string, Path}}}),
    case hb_http:get(Node, Path, Opts#{ <<"http-client">> => httpc }) of
        {ok, Res} ->
            ?event({remote_slot_result, {res, Res}}),
            case hb_util:int(hb_ao:get(<<"status">>, Res, 200, Opts)) of
                200 ->
                    Body = hb_ao:get(<<"body">>, Res, Opts),
                    JSON = hb_json:decode(Body),
                    ?event({got_slot_response, {json, JSON}}),
                    % Convert the JSON object for the latest assignment into the
                    % standardized `~scheduler@1.0' format.
                    A =
                        lib_scheduler_formats:aos2_to_assignment(
                            JSON,
                            Opts
                        ),
                    ?event({got_slot_response, {assignment, A}}),
                    {ok, #{
                        <<"process">> => ProcID,
                        <<"current">> => hb_maps:get(<<"slot">>, A, undefined, Opts),
                        <<"timestamp">> => hb_maps:get(<<"timestamp">>, A, undefined, Opts),
                        <<"block-height">> => hb_maps:get(<<"block-height">>, A, undefined, Opts),
                        <<"block-hash">> => hb_util:encode(<<0:256>>),
                        <<"cache-control">> => <<"no-store">>
                    }};
                _ ->
                    {error, Res}
            end;
        {error, Res} ->
            ?event({remote_slot_error, {error, Res}}),
            {error, Res}
    end.

%% @doc Generate and return a schedule for a process, optionally between
%% two slots -- labelled as `from' and `to'. If the schedule is not local,
%% we redirect to the remote scheduler or proxy based on the node opts.
get_schedule(Base, Req, Opts) ->
    ProcID = hb_util:human_id(find_target_id(Base, Req, Opts)),
    From =
        case hb_ao:get(<<"from">>, Req, not_found, Opts) of
            not_found -> 0;
            X when X < 0 -> 0;
            FromRes -> hb_util:int(FromRes)
        end,
    To =
        case hb_ao:get(<<"to">>, Req, not_found, Opts) of
            not_found -> undefined;
            ToRes -> hb_util:int(ToRes)
        end,
    Format = hb_ao:get(<<"accept">>, Req, <<"application/http">>, Opts),
    ?event(
        {parsed_get_schedule,
            {process, ProcID},
            {from, From},
            {to, To},
            {format, Format}
        }
    ),
    case find_server(ProcID, Base, Opts) of
        {local, _PID} ->
            generate_local_schedule(Format, ProcID, From, To, Opts);
        {redirect, Redirect} ->
            ?event({redirect_received, {redirect, Redirect}}),
            case hb_opts:get(scheduler_follow_redirects, true, Opts) of
                true ->
                    case
                        get_remote_schedule(
                            ProcID,
                            find_process_message(ProcID, Base, undefined, Opts),
                            From,
                            To,
                            Redirect,
                            Opts
                        )
                    of
                        {ok, Res} ->
                            case uri_string:percent_decode(Format) of
                                <<"application/aos-2">> ->
                                    lib_scheduler_formats:assignments_to_aos2(
                                        ProcID,
                                        hb_ao:get(
                                            <<"assignments">>, Res, [], Opts),
                                        hb_util:atom(hb_ao:get(
                                            <<"continues">>, Res, false, Opts)),
                                        Opts
                                    );
                                _ ->
                                    {ok, Res}
                            end;
                        {error, Res} ->
                            {error, Res}
                    end;
                false ->
                    {ok, Redirect}
            end;
        {error, Error} ->
            % No scheduler can be found (a location record that does not
            % validate, say): refuse cleanly, as POST does, never a crash.
            ?event({error_finding_scheduler, {error, Error}}),
            {error, Error}
    end.

%% @doc Get a schedule from a remote scheduler, but first read all of the 
%% assignments from the local cache that we already know about.
get_remote_schedule(RawProcID, Proc, From, To, Redirect, Opts) ->
    % If we are responding to a legacy scheduler request we must add one to the
    % `from' slot to account for the fact that the legacy scheduler gives us
    % the slots _after_ the stated nonce.
    ProcID = without_hint(RawProcID),
    {FromLocalCache, _} = get_local_assignments(ProcID, From, To, Opts),
    ?event(debug_sched,
        {from_local_cache,
            {from, From},
            {to, To},
            {read, length(FromLocalCache)}
        }
    ),
    do_get_remote_schedule(
        ProcID,
        Proc,
        FromLocalCache,
        From + length(FromLocalCache),
        To,
        Redirect,
        Opts
    ).

%% @doc Get a schedule from a remote scheduler, unless we already have already
%% read all of the assignments from the local cache.
do_get_remote_schedule(ProcID, _, LocalAssignments, From, To, _, Opts)
        when (To =/= undefined) andalso (From >= To) ->
    % We already have all of the assignments from the local cache. Return them
    % as a bundle. We set the 'more' to `undefined' to indicate that there may
    % be more assignments to fetch, but we don't know for sure.
    Res = 
        lib_scheduler_formats:assignments_to_bundle(
            ProcID,
            LocalAssignments,
            undefined,
            Opts
        ),
    ?event(debug_sched,
        {returning_remote_schedule_from_only_cache,
            {length, length(LocalAssignments)},
            {from_after_local_cache, From},
            {original_to, To}
        }),
    Res;
do_get_remote_schedule(
        ProcID,
        Proc,
        LocalAssignments,
        From,
        To,
        Redirect,
        Opts
    ) ->
    % We don't have all of the assignments from the local cache, so we need to
    % fetch the rest from the remote scheduler.
    Node = node_from_redirect(Redirect, Opts),
    Variant = hb_ao:get(<<"variant">>, Redirect, <<"ao.N.1">>, Opts),
    ?event(
        {getting_remote_schedule,
            {node, {string, Node}},
            {proc_id, {string, ProcID}},
            {from, From},
            {to, To}
        }
    ),
    MaybeNonce =
        if Variant == <<"ao.TN.1">> -> <<"-nonce">>;
        true -> <<>>
        end,
    FromBin =
        case From of
            undefined -> <<>>;
            From ->
                % The legacy scheduler gives us the slots _after_ the stated 
                % nonce. So we need to subtract one from the nonce to get the
                % correct slot.
                ModFrom =
                    if Variant == <<"ao.TN.1">> -> From - 1;
                    true -> From
                    end,
                <<
                    "&from",
                    MaybeNonce/binary,
                    "=",
                    (integer_to_binary(ModFrom))/binary
                >>
        end,
    ToParam =
        case To of
            undefined -> <<>>;
            To ->
                <<
                    "&to", MaybeNonce/binary, "=", (integer_to_binary(To))/binary
                >>
        end,
    Path =
        case Variant of
            <<"ao.N.1">> ->
                <<
                    ProcID/binary,
                    "/schedule?from=", FromBin/binary, ToParam/binary
                >>;
            <<"ao.TN.1">> ->
                <<
                    ProcID/binary, "?process-id=", ProcID/binary,
                    FromBin/binary, ToParam/binary,
                    "&show-anchor=true&limit=",
                    (hb_util:bin(?MAX_ASSIGNMENT_QUERY_LEN))/binary
                >>
        end,
    ?event({getting_remote_schedule, {node, {string, Node}}, {path, {string, Path}}}),
    case
        hb_http:get(
            Node,
            Path,
            Opts#{
                <<"http-client">> => httpc,
                <<"protocol">> => http2,
                <<"http-client-validate-accessible">> => true
            }
        )
    of
        {ok, Res} ->
            case hb_util:int(hb_ao:get(<<"status">>, Res, 200, Opts)) of
                200 ->
                    {ok, NormSched} = 
                        case Variant of
                            <<"ao.N.1">> ->
                                {ok, Checked} =
                                    check_remote_schedule(
                                        ProcID,
                                        Proc,
                                        From,
                                        To,
                                        Res,
                                        Opts
                                    ),
                                cache_remote_schedule(Variant, ProcID, Checked, Opts),
                                {ok, Checked};
                            <<"ao.TN.1">> ->
                                JSONRes =
                                    hb_json:decode(
                                        hb_ao:get(
                                            <<"body">>,
                                            Res,
                                            <<"">>,
                                            Opts#{ <<"hashpath">> => ignore }
                                        )
                                    ),
                                ?event(debug_aos2, {json_res, {json, JSONRes}}),
                                % Cache only the process's assignments in the
                                % range asked for, once they convert.
                                Filtered =
                                    filter_json_assignments(
                                        ProcID,
                                        JSONRes,
                                        To,
                                        From,
                                        Opts
                                    ),
                                Converted =
                                    lib_scheduler_formats:aos2_to_assignments(
                                        ProcID,
                                        Filtered,
                                        Opts
                                    ),
                                cache_remote_schedule(Variant, ProcID, Filtered, Opts),
                                Converted
                        end,
                    % Add existing local assignments we read to the remote schedule.
                    % In order to do this, we need to first convert the remote
                    % assignments to a list, maintaining the order of the keys.
                    RemoteAssignments =
                        hb_util:message_to_ordered_list(
                            hb_ao:normalize_keys(
                                hb_ao:get(
                                    <<"assignments">>,
                                    NormSched,
                                    Opts
                                ),
								Opts
                            )
                        ),
                    % Merge the local assignments with the remote assignments,
                    % and normalize the keys.
                    Merged =
                        lib_scheduler_formats:assignments_to_bundle(
                            ProcID,
                            MergedAssignments = LocalAssignments ++ RemoteAssignments,
                            hb_ao:get(<<"continues">>, NormSched, false, Opts),
                            Opts
                        ),
                    ?event(debug_sched,
                        {returning_remote_schedule,
                            {length, length(MergedAssignments)},
                            {from_local_cache, length(LocalAssignments)},
                            {from_remote_cache, length(RemoteAssignments)}
                        }
                    ),
                    Merged
            end;
        {error, Res} ->
            ?event(push, {remote_schedule_result, {res, Res}}, Opts),
            {error, Res}
    end.

%% @doc Cache a schedule received from a remote scheduler.
cache_remote_schedule(<<"ao.TN.1">>, ProcID, Schedule, Opts) ->
    % If the schedule has a variant of ao.TN.1, we add this to the raw assignment
    % before caching it.
    ModSchedule =
        lists:map(
            fun(Assignment) ->
                Assignment#{
                    <<"variant">> => <<"ao.TN.1">>,
                    <<"slot">> =>
                        hb_maps:get(<<"cursor">>, Assignment, undefined, Opts),
                    <<"process">> => ProcID
                }
            end,
            hb_util:ok(hb_maps:find(<<"edges">>, Schedule, Opts))
        ),
    cache_remote_schedule(common, ProcID, ModSchedule, Opts);
cache_remote_schedule(<<"ao.N.1">>, ProcID, Schedule, Opts) ->
    Assignments =
        hb_ao:get(
            <<"assignments">>,
            Schedule,
            Opts#{ <<"hashpath">> => ignore }
        ),
    cache_remote_schedule(common, ProcID, Assignments, Opts);
cache_remote_schedule(_, ProcID, Schedule, Opts) ->
    Cacher =
        fun() ->
            ?event(debug_sched, {caching_remote_schedule, {schedule, Schedule}}),
            lists:foreach(
                fun(Assignment) ->
                    % We do not care about the result of the write because it is only
                    % an additional cache.
                    ?event(debug_sched,
                        {writing_assignment,
                            {assignment, hb_maps:get(<<"slot">>, Assignment, undefined, Opts)}
                        }
                    ),
                    case dev_scheduler_cache:write(ProcID, Assignment, Opts) of
                        ok -> ok;
                        Error ->
                            ?event(error,
                                {remote_schedule_cache_write_failed,
                                    {proc_id, ProcID}, {error, Error}})
                    end
                end,
                AssignmentList =
                    hb_util:message_to_ordered_list(
                        hb_maps:without(
                            [<<"priv">>],
                            hb_ao:normalize_keys(Schedule, Opts),
                            Opts
                        )
                    )
            ),
            ?event(debug_sched,
                {caching_remote_schedule, {assignments, length(AssignmentList)}}
            )
        end,
    case hb_opts:get(scheduler_async_remote_cache, true, Opts) of
        true -> spawn(Cacher);
        false -> Cacher()
    end.

%% @doc Return a schedule from a remote scheduler with the assignments before
%% the first that none of the process's schedulers signed, or whose signed keys
%% do not give the process and a slot in the range asked for. Each assignment
%% keeps only its signed keys. If we refuse an assignment, we log it, and set
%% `continues' to `true' so that a client does not take the assignments
%% returned as the whole schedule.
check_remote_schedule(ProcID, Proc, From, To, Schedule, Opts) ->
    Schedulers =
        parse_schedulers(
            hb_ao:get_first(
                [
                    {Proc, <<"scheduler">>},
                    {Proc, <<"scheduler-location">>}
                ],
                [],
                Opts
            )
        ),
    Assignments =
        hb_util:message_to_ordered_list(
            hb_ao:normalize_keys(
                hb_ao:get(
                    <<"assignments">>,
                    Schedule,
                    Opts#{ <<"hashpath">> => ignore }
                ),
                Opts
            )
        ),
    case
        lists:splitwith(
            fun(Assignment) ->
                lists:any(
                    fun(Scheduler) ->
                        hb_message:verify(Assignment, [Scheduler], Opts)
                    end,
                    Schedulers
                ) andalso is_slot(ProcID, From, To, Assignment, Opts)
            end,
            Assignments
        )
    of
        {Signed, []} ->
            lib_scheduler_formats:assignments_to_bundle(
                ProcID,
                signed_keys(Signed, Opts),
                hb_ao:get(<<"continues">>, Schedule, false, Opts),
                Opts
            );
        {Signed, [Refused | _]} ->
            ?event(warning,
                {refusing_remote_assignment,
                    {proc_id, ProcID},
                    {slot, hb_maps:get(<<"slot">>, Refused, undefined, Opts)},
                    {signers, hb_message:signers(Refused, Opts)}
                }
            ),
            lib_scheduler_formats:assignments_to_bundle(
                ProcID,
                signed_keys(Signed, Opts),
                true,
                Opts
            )
    end.

%% @doc Whether the signed keys of an assignment give the process, and a slot
%% in the range asked for.
is_slot(ProcID, From, To, Assignment, Opts) ->
    case hb_message:with_only_committed(Assignment, Opts) of
        {ok, #{ <<"process">> := ProcID, <<"slot">> := Slot }} ->
            hb_util:int(Slot) >= From andalso
                (To == undefined orelse hb_util:int(Slot) =< To);
        _ -> false
    end.

%% @doc The signed keys of each assignment.
signed_keys(Assignments, Opts) ->
    [hb_util:ok(hb_message:with_only_committed(A, Opts)) || A <- Assignments].

%% @doc Get the node URL from a redirect. If `hb_hostname:is_blocked/2'
%% blocks the host of its `location', throw `blocked_host'.
node_from_redirect(Redirect, Opts) ->
    Location = hb_ao:get(<<"location">>, Redirect, Opts),
    case hb_hostname:is_blocked(Location, Opts) of
        true -> throw(blocked_host);
        false -> ok
    end,
    uri_string:recompose(
        (
            hb_maps:remove(
                query,
                uri_string:parse(Location),
				Opts
            )
        )#{path => <<"/">>}
    ).

%% @doc Filter JSON assignment results from a remote legacy scheduler: keep the
%% assignments of the process with a nonce in the range asked for.
filter_json_assignments(ProcID, JSONRes, To, From, Opts) ->
    Edges = hb_maps:get(<<"edges">>, JSONRes, [], Opts),
    Filtered =
        lists:filter(
            fun(Edge) ->
                Node = hb_maps:get(<<"node">>, Edge, undefined, Opts),
                Assignment = hb_maps:get(<<"assignment">>, Node, undefined, Opts),
                Tags = hb_maps:get(<<"tags">>, Assignment, undefined, Opts),
                Nonces = 
                    lists:filtermap(
                        fun(#{ <<"name">> := <<"Nonce">>, <<"value">> := Nonce }) ->
                            {true, hb_util:int(Nonce)};
                           (_) -> false
                    end,
                    Tags
                ),
                Nonce = hd(Nonces),
                ?event({filter, {nonce, Nonce}, {from, From}, {to, To}}),
                [ProcID] ==
                    [V || #{ <<"name">> := <<"Process">>, <<"value">> := V } <- Tags]
                    andalso Nonce >= From andalso Nonce =< To
            end,
            Edges
        ),
    ?event({filtered, {length, length(Filtered)}, {edges, Filtered}}),
    JSONRes#{ <<"edges">> => Filtered }.

post_remote_schedule(RawProcID, Redirect, OnlyCommitted, Opts) ->
    RemoteOpts =
        Opts#{
            <<"http-client">> => httpc,
            <<"http-client-validate-accessible">> => true
        },
    ProcID = without_hint(RawProcID),
    Node = node_from_redirect(Redirect, Opts),
    Variant = hb_ao:get(<<"variant">>, Redirect, <<"ao.N.1">>, Opts),
    case Variant of
        <<"ao.N.1">> ->
            PostMsg = #{
                <<"path">> => << ProcID/binary, "/schedule">>,
                <<"body">> => OnlyCommitted,
                <<"method">> => <<"POST">>
            },
            hb_http:post(Node, PostMsg, RemoteOpts);
        <<"ao.TN.1">> ->
            % Ensure that the message is signed with ANS-104.
            WithANS104Comms =
                hb_message:with_commitments(
                    #{ <<"commitment-device">> => <<"ans104@1.0">> },
                    OnlyCommitted,
                    Opts
                ),
            ?event(debug_downgrade,
                {with_ans104_comms,
                    {only_committed, OnlyCommitted},
                    {with_only_ans104_comms, WithANS104Comms}
                }
            ),
            case hb_message:signers(WithANS104Comms, Opts) of
                [] ->
                    {error, #{
                        <<"status">> => 422,
                        <<"body">> =>
                            <<
                                "Process resides on legacy scheduler. ",
                                "Message must be signed with ANS-104."
                            >>
                    }};
                _ ->
                    % The message is signed with ANS-104, so we can post it to
                    % the legacy scheduler.
                    post_legacy_schedule(ProcID, WithANS104Comms, Node, RemoteOpts)
            end
    end.

post_legacy_schedule(ProcID, OnlyCommitted, Node, Opts) ->
    ?event({encoding_for_legacy_scheduler, {node, {string, Node}}}),
    Encoded =
        try
            Item =
                hb_message:convert(
                    OnlyCommitted,
                    <<"ans104@1.0">>,
                    Opts
                ),
            ?event(
                {encoded_for_legacy_scheduler,
                    {item, Item},
                    {exact, {explicit, Item}}
                }
            ),
            {ok, ar_bundles:serialize(Item)}
        catch
            Class:Reason ->
                {error,
                    #{
                        <<"status">> => 422,
                        <<"body">> =>
                            <<
                                "Failed to encode message for legacy scheduler on ",
                                Node/binary,
                                ". Try different encoding?"
                            >>,
                        <<"class">> => Class,
                        <<"reason">> =>
                            iolist_to_binary(io_lib:format("~p", [Reason]))
                    }
                }
        end,
    case Encoded of
        {error, EncodingErr} ->
            ?event({could_not_encode_for_legacy_scheduler, {error, EncodingErr}}),
            {error, #{
                <<"status">> => 422,
                <<"body">> =>
                    <<"Incorrect encoding. Scheduler has variant: ao.TN.1">>
                }
            };
        {ok, Body} ->
            ?event({encoded_for_legacy_scheduler, {encoded, Body}}),
            PostMsg = #{
                <<"path">> => P = <<"/">>,
                <<"body">> => Body,
                <<"method">> => <<"POST">>
            },
            ?event({posting_to_remote_legacy_scheduler,
                {node, {string, Node}},
                {path, {string, P}},
                {process_id, {string, ProcID}}
            }),
            LegacyOpts =
                Opts#{
                    <<"protocol">> => http2,
                    <<"http-client-validate-accessible">> => true
                },
            case hb_http:post(Node, PostMsg, LegacyOpts) of
                {ok, PostRes} ->
                    ?event({remote_schedule_result, PostRes}),
                    JSONRes =
                        hb_json:decode(
                            hb_ao:get(<<"body">>, PostRes, Opts)
                        ),
                    % Legacy SUs return only the ID of the assignment, so we need
                    % to read and return it.
                    ID = hb_maps:get(<<"id">>, JSONRes, undefined, Opts),
                    ?event({remote_schedule_result_id, ID, {json, JSONRes}}),
                    LegacyPath = << ID/binary, "?process-id=", ProcID/binary>>,
                    case hb_http:get(Node, LegacyPath, LegacyOpts) of
                        {ok, AssignmentRes} ->
                            ?event({received_full_assignment, AssignmentRes}),
                            AssignmentJSON =
                                hb_json:decode(
                                    hb_ao:get(<<"body">>, AssignmentRes, Opts)
                                ),
                            ?event({assignment_json, AssignmentJSON}),
                            Assignment =
                                lib_scheduler_formats:aos2_to_assignment(
                                    AssignmentJSON,
                                    Opts
                                ),
                            {ok, Assignment};
                        {error, PostErr} -> {error, PostErr}
                    end;
                {error, Resp = #{ <<"status">> := 404 }} ->
                    ?event(
                        {legacy_scheduler_not_found,
                            {url, {string, P}},
                            {resp, Resp}
                        }
                    ),
                    {error, Resp};
                {error, PostRes} ->
                    ?event({remote_schedule_proxy_error, {error, PostRes}}),
                    {error, PostRes}
            end
    end.

%%% Private methods

%% @doc Find the schedule ID from a given request. The precidence order for 
%% search is as follows:
%% 1. `ToSched/id' when `ToSched' has `type: Process'
%% 2. `ToSched/target' when `ToSched' has a `target' key
%% 2. `Req/target'
%% 3. `Req/id' when `Req' has `type: Process'
%% 4. `Base/process/id'
%% 5. `Base/id' when `Base' has `type: Process'
%% 6. `Req/id'
find_target_id(Base, Req, ToSched, Opts) ->
    case hb_ao:get(<<"type">>, ToSched, not_found, Opts) of
        <<"Process">> ->
            lib_process:process_id(ToSched, #{}, Opts);
        _ ->
            case hb_ao:get(<<"target">>, ToSched, not_found, Opts) of
                not_found -> find_target_id(Base, Req, Opts);
                Target -> validate_target(Target)
            end
    end.
find_target_id(Base, Req, Opts) ->
    TempOpts = Opts#{ <<"hashpath">> => ignore },
    Res = case hb_ao:resolve(Req, <<"target">>, TempOpts) of
        {ok, Target} ->
            % ID found at Req/target
            validate_target(Target);
        _ ->
            case hb_ao:resolve(Req, <<"type">>, TempOpts) of
                {ok, <<"Process">>} ->
                    % Req is a Process, so the ID is at Req/id
                    lib_process:process_id(Req, #{}, Opts);
                _ ->
                    case hb_ao:resolve(Base, <<"process">>, TempOpts) of
                        {ok, _Process} ->
                            lib_process:process_id(Base, #{}, Opts);
                        _ ->
                            % Does the message have a type of process?
                            case hb_ao:get(<<"type">>, Base, TempOpts) of
                                <<"Process">> ->
                                    % Yes: Base is the process.
                                    lib_process:process_id(Base, #{}, Opts);
                                _ ->
                                    % No: Req is the target process.
                                    lib_process:process_id(Req, #{}, Opts)
                            end
                end
            end
    end,
    ?event({found_id, {id, Res}, {base, Base}, {req, Req}}),
    Res.

%% @doc Search the given base and request message pair to find the message to
%% schedule. The precidence order for search is as follows:
%% 1. A key in `Req' with the value `self', indicating that the entire message
%%    is the subject.
%% 2. A key in `Req' with another value, present in that message.
%% 3. The body of `Req', if it is a message.
%% 4. The message itself.
find_message_to_schedule(Base, Req, Opts) ->
    Subject =
        hb_ao:get(
            <<"subject">>,
            Req,
            not_found,
            Opts#{ <<"hashpath">> => ignore }
        ),
    case Subject of
        <<"base">> -> Base;
        <<"self">> -> Req;
        not_found ->
            % If `Req' has no body, or its body is a literal, such as the data
            % of an ANS-104 item, schedule `Req' itself.
            case
                hb_ao:get(<<"body">>, Req, Opts#{ <<"hashpath">> => ignore })
            of
                Body when is_map(Body) -> Body;
                _ -> Req
            end;
        Subject ->
            hb_ao:get(Subject, Req, Opts#{ <<"hashpath">> => ignore })
    end.

%% @doc Generate a `GET /schedule' response for a process.
generate_local_schedule(Format, ProcID, From, To, Opts) ->
    ?event(
        {servicing_request_for_assignments,
            {proc_id, ProcID},
            {from, From},
            {to, To}
        }
    ),
    ?event(generating_schedule_from_local_server),
    {Assignments, More} = get_local_assignments(ProcID, From, To, Opts),
    ?event({got_assignments, length(Assignments), {more, More}}),
    % A slot this node scheduled that cannot be read now (the cold tier is
    % away, or slow) ends the page there, and the page says the schedule
    % continues: never a short page that says the schedule ends there. Only a
    % page with nothing before that slot is a 503. Throwing the slots already
    % read away cost the whole page again on every retry: public served
    % 500-slot pages of YAP's old schedule at ~20 ms a slot and dropped them
    % at the first busy cold read (2026-12-17, ~4 slots/s reached the
    % follower).
    case unreadable_slot(ProcID, From, To, length(Assignments), Opts) of
        {unreadable, Slot} when Assignments =:= [] ->
            ?event(warning, {schedule_slot_unreadable, ProcID, Slot}),
            {error, #{ <<"status">> => 503, <<"retry-after">> => 5,
                       <<"body">> => <<"Slot ", (integer_to_binary(Slot))/binary,
                                       " cannot be read now. Retry.">> }};
        {unreadable, Slot} ->
            ?event(warning, {schedule_slot_unreadable, ProcID, Slot}),
            format_schedule(Format, ProcID, Assignments, true, Opts);
        ok -> format_schedule(Format, ProcID, Assignments, More, Opts)
    end.

%% Format a page by the `Accept' header.
format_schedule(Format, ProcID, Assignments, More, Opts) ->
    FormatterFun =
        case uri_string:percent_decode(Format) of
            <<"application/aos-2">> ->
                fun lib_scheduler_formats:assignments_to_aos2/4;
            _ ->
                fun lib_scheduler_formats:assignments_to_bundle/4
        end,
    Res = FormatterFun(ProcID, Assignments, More, Opts),
    ?event({assignments_bundle_outbound, {format, Format}, {res, Res}}),
    Res.

%% @doc The first slot a page stopped short of, if it is one this node holds
%% durably (at or below its head): a slot that exists and could not be read.
unreadable_slot(ProcID, From, To, Read, Opts) ->
    Next = From + Read,
    Head =
        case dev_scheduler_cache:latest(ProcID, Opts) of
            {Latest, _} -> min(Latest, dev_scheduler_cache:durable(ProcID));
            not_found -> -1
        end,
    Last =
        case To of
            undefined -> Head;
            _ -> min(To, From + ?MAX_ASSIGNMENT_QUERY_LEN)
        end,
    case Next =< min(Last, Head) of
        true -> {unreadable, Next};
        false -> ok
    end.

%% @doc Get the assignments for a process, and whether the request was truncated.
get_local_assignments(ProcID, From, undefined, Opts) ->
    case dev_scheduler_cache:latest(ProcID, Opts) of
        not_found ->
            % No assignments in cache.
            {[], false};
        {Slot, _} ->
            get_local_assignments(
                ProcID, From, min(Slot, dev_scheduler_cache:durable(ProcID)), Opts)
    end;
get_local_assignments(ProcID, From, RequestedTo, Opts) ->
    ?event({handling_req_to_get_assignments, ProcID, {from, From}, {to, RequestedTo}}),
    ComputedTo =
        case (RequestedTo - From) > ?MAX_ASSIGNMENT_QUERY_LEN of
            true -> From + ?MAX_ASSIGNMENT_QUERY_LEN;
            false -> RequestedTo
        end,
    {
        read_local_assignments(ProcID, From, ComputedTo, Opts),
        ComputedTo < RequestedTo
    }.

%% @doc Get the assignments for a process.
read_local_assignments(_ProcID, From, To, _Opts) when From > To ->
    [];
read_local_assignments(ProcID, CurrentSlot, To, Opts) ->
    case dev_scheduler_cache:read_durable(ProcID, CurrentSlot, Opts) of
        not_found ->
            % No assignment found in cache.
            [];
        {ok, Assignment} ->
            [
                Assignment
                | read_local_assignments(
                    ProcID,
                    CurrentSlot + 1,
                    To,
                    Opts
                )
            ]
    end.

%% @doc Returns the current state of the scheduler.
checkpoint(State) -> {ok, State}.

%%% Tests

%% @doc Generate a _transformed_ process message, not as they are generated 
%% by users. See `dev_process' for examples of AO process messages.
test_process() -> test_process(#{ <<"priv-wallet">> => hb:wallet()}).
test_process(#{ <<"priv-wallet">> := Wallet})  ->
    test_process(hb_util:human_id(ar_wallet:to_address(Wallet)));
test_process(Address) ->
    #{
        <<"device">> => <<"scheduler@1.0">>,
        <<"device-stack">> => [<<"cron@1.0">>, <<"wasm-64@1.0">>],
        <<"image">> => <<"wasm-image-id">>,
        <<"type">> => <<"Process">>,
        <<"scheduler-location">> => Address,
        <<"test-random-seed">> => rand:uniform(1337)
    }.

status_test_parallel() ->
    start(),
    ?assertMatch(
        #{<<"processes">> := Processes,
            <<"address">> := Address}
            when is_list(Processes) and is_binary(Address),
        hb_ao:get(status, test_process())
    ).

register_new_process_test_parallel() ->
    start(),
    Opts = #{ <<"priv-wallet">> => hb:wallet() },
    Base = hb_message:commit(test_process(Opts), Opts),
    ?event({test_registering_new_process, {msg, Base}}),
    % A node with `scheduling-mode: disabled' starts no scheduler.
    ?assertThrow(
        {scheduling_disabled_on_node, _},
        hb_ao:resolve(
            Base,
            #{
                <<"method">> => <<"POST">>,
                <<"path">> => <<"schedule">>,
                <<"body">> => Base
            },
            #{ <<"scheduling-mode">> => disabled }
        )
    ),
    ?assertMatch({ok, _},
        hb_ao:resolve(
            Base,
            #{
                <<"method">> => <<"POST">>,
                <<"path">> => <<"schedule">>,
                <<"body">> => Base
            },
            #{}
        )
    ),
    ?event({status_response, Base}),
    Procs = hb_ao:get(<<"processes">>, hb_ao:get(status, Base)),
    ?event({procs, Procs}),
    ?assert(
        lists:member(
            hb_util:id(Base, all),
            hb_ao:get(<<"processes">>, hb_ao:get(status, Base))
        )
    ).

%% @doc A base that carries process A must not provide the process definition
%% for a schedule request addressed to an unrelated process B.
schedule_does_not_borrow_another_process_test_parallel() ->
    start(),
    Opts = #{ <<"priv-wallet">> => hb:wallet() },
    A = hb_message:commit(test_process(), Opts),
    B =
        hb_message:commit(
            (test_process())#{ <<"test-random-seed">> => <<"target-b">> },
            Opts
        ),
    BID = hb_util:human_id(hb_message:id(B, all, Opts)),
    Base = #{ <<"device">> => <<"scheduler@1.0">>, <<"process">> => A },
    Req = #{
        <<"path">> => <<"schedule">>,
        <<"method">> => <<"POST">>,
        <<"target">> => BID,
        <<"body">> =>
            hb_message:commit(
                #{ <<"type">> => <<"Message">>, <<"test-key">> => <<"x">> },
                Opts
            )
    },
    ?assertThrow(
        {process_not_available, BID},
        hb_ao:resolve(Base, Req, Opts)
    ),
    ?assertEqual(not_found, dev_scheduler_cache:read(BID, 0, Opts)).

schedule_message_and_get_slot_test_parallel() ->
    start(),
    Base = hb_message:commit(test_process(), #{ <<"priv-wallet">> => hb:wallet() }),
    MkReq =
        fun() ->
            #{
                <<"path">> => <<"schedule">>,
                <<"method">> => <<"POST">>,
                <<"body">> =>
                    hb_message:commit(#{
                        <<"type">> => <<"Message">>,
                        <<"test-key">> => <<"true">>
                    }, #{ <<"priv-wallet">> => hb:wallet() })
            }
        end,
    Req = MkReq(),
    {ok, First} = hb_ao:resolve(Base, Req, #{}),
    % The key that signed it is known not to be a process (`hb_signers').
    ?assert(hb_signers:known(hb_util:human_id(ar_wallet:to_address(hb:wallet())), #{})),
    ?assertMatch({ok, _}, hb_ao:resolve(Base, MkReq(), #{})),
    % The same signed message again is refused, naming its slot.
    FirstSlot = hb_ao:get(<<"slot">>, First, #{}),
    ?assertMatch(
        {error, #{ <<"status">> := 409, <<"slot">> := FirstSlot }},
        hb_ao:resolve(Base, Req, #{})),
    Res = #{
        <<"path">> => <<"slot">>,
        <<"method">> => <<"GET">>,
        <<"process">> => lib_process:process_id(Base, #{}, #{})
    },
    ?event({pg, dev_scheduler_registry:get_processes()}),
    ?event({getting_schedule, {msg, Res}}),
    ?assertMatch({ok, #{ <<"current">> := CurrentSlot }}
            when CurrentSlot > 0,
        hb_ao:resolve(Base, Res, #{})),
    % If the store cannot list the slots after a restart (its `from-list'
    % raises), the request fails, and slot 0 is not assigned again.
    Server = dev_scheduler_registry:find(hb_util:id(Base, all)),
    Monitor = monitor(process, Server),
    dev_scheduler_server:stop(Server),
    receive {'DOWN', Monitor, process, Server, _} -> ok end,
    [Store | _] = hb_opts:get(store, [], #{}),
    Raising = Store#{ <<"from-list">> => <<"~json@1.0/deserialize">> },
    ?assertError(
        function_clause,
        hb_ao:resolve(Base, Req, #{ <<"store">> => Raising })
    ).

%% @doc A scheduling mode given as a binary, which is how a JSON config file
%% delivers it, still confirms every message. Before, a binary matched none of
%% the confirmation branches and every request waited out the 10 s timeout.
schedule_with_binary_mode_test_parallel() ->
    start(),
    lists:foreach(
        fun(Mode) ->
            Opts = #{
                <<"priv-wallet">> => hb:wallet(),
                <<"scheduling-mode">> => Mode,
                <<"scheduler-publish-remote">> => false
            },
            Base = hb_message:commit(test_process(), Opts),
            MkReq =
                fun() ->
                    #{
                        <<"path">> => <<"schedule">>,
                        <<"method">> => <<"POST">>,
                        <<"body">> =>
                            hb_message:commit(
                                #{ <<"type">> => <<"Message">>, <<"test-key">> => Mode },
                                Opts
                            )
                    }
                end,
            Start = erlang:monotonic_time(millisecond),
            ?assertMatch({ok, _}, hb_ao:resolve(Base, MkReq(), Opts)),
            ?assertMatch({ok, _}, hb_ao:resolve(Base, MkReq(), Opts)),
            ?assert(erlang:monotonic_time(millisecond) - Start < 5000)
        end,
        [<<"aggressive">>, <<"local_confirmation">>, <<"remote_confirmation">>]
    ).

redirect_to_hint_test_parallel() ->
    start(),
    RandAddr = hb_util:human_id(crypto:strong_rand_bytes(32)),
    TestLoc = <<"http://test.computer">>,
    Base =
        hb_message:commit(
            test_process(<< RandAddr/binary, "?hint=", TestLoc/binary>>),
            #{ <<"priv-wallet">> => hb:wallet() }
        ),
    Req = #{
        <<"path">> => <<"schedule">>,
        <<"method">> => <<"POST">>,
        <<"body">> => Base
    },
    ?assertMatch(
        {ok, #{ <<"location">> := Location }} when is_binary(Location),
        hb_ao:resolve(
            Base,
            Req,
            #{
                <<"scheduler-follow-hints">> => true,
                <<"scheduler-follow-redirects">> => false
            }
        )
    ).

redirect_from_graphql_test_parallel_() ->
    {timeout, 60, fun redirect_from_graphql/0}.
redirect_from_graphql() ->
    start(),
    Opts =
        #{ <<"store">> =>
            [
                #{ <<"store-module">> => hb_store_fs, <<"name">> => <<"cache-mainnet">> },
                #{ <<"store-module">> => hb_store_gateway, <<"store">> => [] }
            ]
        },
    {ok, Msg} = hb_cache:read(<<"0syT13r0s0tgPmIed95bJnuSqaD29HQNN8D3ElLSrsc">>, Opts),
    % The legacynet scheduler's gateway location record (ao.TN.1) carries no
    % nonce, and a nonce-less record is refused as a routing hint
    % (dev_location:validate_gateway_location/3). The redirect is therefore a
    % clean 404, not a location.
    ?assertMatch(
        {error, #{ <<"status">> := 404 }},
        hb_ao:resolve(
            Msg,
            #{
                <<"path">> => <<"schedule">>,
                <<"method">> => <<"POST">>,
                <<"body">> =>
                    hb_message:commit(#{
                        <<"type">> => <<"Message">>,
                        <<"target">> =>
                            <<"0syT13r0s0tgPmIed95bJnuSqaD29HQNN8D3ElLSrsc">>,
                        <<"test-key">> => <<"Test-Val">>
                    },
                    #{ <<"priv-wallet">> => hb:wallet() }
                )
            },
            #{
                <<"scheduler-follow-redirects">> => false
            }
        )
    ).

get_local_schedule_test_parallel() ->
    start(),
    Base = hb_message:commit(test_process(), #{ <<"priv-wallet">> => hb:wallet() }),
    Req = #{
        <<"path">> => <<"schedule">>,
        <<"method">> => <<"POST">>,
        <<"body">> =>
            hb_message:commit(#{
                <<"type">> => <<"Message">>,
                <<"test-key">> => <<"Test-Val">>
            }, #{ <<"priv-wallet">> => hb:wallet() })
    },
    Res = #{
        <<"path">> => <<"schedule">>,
        <<"method">> => <<"POST">>,
        <<"body">> =>
            hb_message:commit(#{
                <<"type">> => <<"Message">>,
                <<"test-key">> => <<"Test-Val-2">>
            }, #{ <<"priv-wallet">> => hb:wallet() })
    },
    ?assertMatch({ok, _}, hb_ao:resolve(Base, Req, #{})),
    ?assertMatch({ok, _}, hb_ao:resolve(Base, Res, #{})),
    ?assertMatch(
        {ok, _},
        hb_ao:resolve(Base, #{
            <<"method">> => <<"GET">>,
            <<"path">> => <<"schedule">>,
            <<"target">> => hb_util:id(Base)
        },
        #{})
    ).

%%% `on/schedule' hook tests

%% @doc A hook handler that sends each request it is given to the test
%% process, then answers `Reply(HookReq)'.
recording_hook(Reply) ->
    Self = self(),
    #{
        <<"device">> => #{
            schedule =>
                fun(_, HookReq, _) ->
                    Self ! {schedule_hook, HookReq},
                    Reply(HookReq)
                end
        }
    }.

hook_opts(Handler) -> #{ <<"on">> => #{ <<"schedule">> => Handler } }.

%% The hook requests received so far, oldest first.
hook_requests() ->
    receive {schedule_hook, HookReq} -> [HookReq | hook_requests()]
    after 0 -> []
    end.

hook_sched_req(Value) ->
    #{
        <<"path">> => <<"schedule">>,
        <<"method">> => <<"POST">>,
        <<"body">> =>
            hb_message:commit(
                #{ <<"type">> => <<"Message">>, <<"test-key">> => Value },
                #{ <<"priv-wallet">> => hb:wallet() }
            )
    }.

current_slot(Base) ->
    {ok, #{ <<"current">> := Current }} =
        hb_ao:resolve(
            Base,
            #{
                <<"path">> => <<"slot">>,
                <<"method">> => <<"GET">>,
                <<"process">> => lib_process:process_id(Base, #{}, #{})
            },
            #{}
        ),
    hb_util:int(Current).

%% @doc A hook that refuses: the request fails with the hook's status (403
%% when it gives none), and nothing is assigned or written -- the slot does
%% not move, and the same signed message is assigned, not refused as a
%% duplicate, once no hook stands in its way.
schedule_hook_refuses_test_parallel() ->
    start(),
    Base = hb_message:commit(test_process(), #{ <<"priv-wallet">> => hb:wallet() }),
    {ok, _} = hb_ao:resolve(Base, hook_sched_req(<<"first">>), #{}),
    Before = current_slot(Base),
    Req = hook_sched_req(<<"refused">>),
    Refuse =
        hook_opts(recording_hook(fun(_) ->
            {error, #{ <<"status">> => 402, <<"body">> => <<"Payment required.">> }}
        end)),
    ?assertMatch({error, #{ <<"status">> := 402 }}, hb_ao:resolve(Base, Req, Refuse)),
    [HookReq] = hook_requests(),
    ?assertEqual(
        hb_message:id(maps:get(<<"body">>, Req), signed, #{}),
        hb_message:id(maps:get(<<"body">>, HookReq), signed, #{})
    ),
    ?assertEqual(
        hb_util:human_id(lib_process:process_id(Base, #{}, #{})),
        maps:get(<<"process">>, HookReq)
    ),
    ?assertEqual(<<"local">>, maps:get(<<"source">>, HookReq)),
    ?assertNot(maps:is_key(<<"from-process">>, HookReq)),
    ?assertEqual(<<"kernel">>, hb_private:get(<<"hook-caller">>, HookReq, #{})),
    ?assertEqual(Before, current_slot(Base)),
    Bare = hook_opts(recording_hook(fun(_) -> {error, <<"No.">>} end)),
    ?assertMatch({error, #{ <<"status">> := 403 }}, hb_ao:resolve(Base, Req, Bare)),
    ?assertEqual(Before, current_slot(Base)),
    {ok, Assignment} = hb_ao:resolve(Base, Req, #{}),
    ?assertEqual(Before + 1, hb_util:int(hb_ao:get(<<"slot">>, Assignment, #{}))),
    ?assertEqual(Before + 1, current_slot(Base)).

%% @doc A hook that allows: any result but an error is assigned, including a
%% handler that fails (`{failure, _}').
schedule_hook_allows_test_parallel() ->
    start(),
    Base = hb_message:commit(test_process(), #{ <<"priv-wallet">> => hb:wallet() }),
    {ok, _} = hb_ao:resolve(Base, hook_sched_req(<<"first">>), #{}),
    lists:foreach(
        fun({N, Reply}) ->
            Before = current_slot(Base),
            {ok, Assignment} =
                hb_ao:resolve(
                    Base,
                    hook_sched_req(hb_util:bin(N)),
                    hook_opts(recording_hook(Reply))
                ),
            ?assertEqual(Before + 1, hb_util:int(hb_ao:get(<<"slot">>, Assignment, #{}))),
            ?assertMatch([#{ <<"source">> := <<"local">> }], hook_requests())
        end,
        [
            {1, fun(HookReq) -> {ok, HookReq} end},
            {2, fun(_) -> {ok, <<"anything">>} end},
            {3, fun(_) -> {failure, <<"broken">>} end}
        ]
    ).

%% @doc No `on/schedule' handler, even beside other hooks: the lookup finds
%% nothing, and scheduling is as before.
schedule_hook_absent_test_parallel() ->
    start(),
    Other = #{ <<"on">> => #{ <<"request">> => recording_hook(fun(R) -> {ok, R} end) } },
    ?assertEqual([], hb_hook:find(<<"schedule">>, #{})),
    ?assertEqual([], hb_hook:find(<<"schedule">>, Other)),
    Base = hb_message:commit(test_process(), #{ <<"priv-wallet">> => hb:wallet() }),
    {ok, _} = hb_ao:resolve(Base, hook_sched_req(<<"first">>), Other),
    Before = current_slot(Base),
    {ok, _} = hb_ao:resolve(Base, hook_sched_req(<<"second">>), Other),
    ?assertEqual(Before + 1, current_slot(Base)),
    ?assertEqual([], hook_requests()).

%% @doc A message that arrives through the HTTP request path is marked `http'
%% (p4 has priced that request), whatever its tags say, and a refusal reaches
%% the client with the hook's status and assigns nothing.
http_schedule_hook_test_parallel_() ->
    {timeout, 60, fun http_schedule_hook/0}.
http_schedule_hook() ->
    start(),
    Refuse = atomics:new(1, []),
    Hook =
        recording_hook(fun(HookReq) ->
            case atomics:get(Refuse, 1) of
                0 -> {ok, HookReq};
                1 -> {error, #{ <<"status">> => 402, <<"body">> => <<"Pay first.">> }}
            end
        end),
    {N, Opts} = http_init(hook_opts(Hook)),
    PMsg = hb_message:commit(test_process(Opts), Opts),
    {ok, _} =
        hb_http:post(
            N,
            hb_message:commit(
                #{
                    <<"path">> => <<"/~scheduler@1.0/schedule">>,
                    <<"method">> => <<"POST">>,
                    <<"body">> => PMsg
                },
                Opts
            ),
            Opts
        ),
    {ok, _} =
        http_post_schedule_sign(
            N,
            #{ <<"source">> => <<"delivery">>, <<"schedule-source">> => <<"delivery">> },
            PMsg,
            Opts
        ),
    ?assertMatch(
        [#{ <<"source">> := <<"http">> }, #{ <<"source">> := <<"http">> }],
        hook_requests()
    ),
    atomics:put(Refuse, 1, 1),
    ?assertMatch(
        {error, #{ <<"status">> := 402 }},
        http_post_schedule_sign(N, #{ <<"inner">> => <<"refused">> }, PMsg, Opts)
    ),
    ?assertMatch([#{ <<"source">> := <<"http">> }], hook_requests()),
    ?assertMatch({ok, #{ <<"current">> := 1 }}, http_get_slot(N, PMsg)).

%% @doc A handler's refusal of a delivery is always a 402, which its deliverer
%% retries: a handler cannot make a deliverer drop (400, 413), redirect (307)
%% or finish (200, 409) a message. Any other refusal keeps an error status,
%% and one that gives a success status is a 403.
schedule_hook_refusal_status_test_parallel() ->
    start(),
    Base = hb_message:commit(test_process(), #{ <<"priv-wallet">> => hb:wallet() }),
    {ok, _} = hb_ao:resolve(Base, hook_sched_req(<<"first">>), #{}),
    Refuse =
        fun(Status) ->
            hook_opts(recording_hook(fun(_) -> {error, #{ <<"status">> => Status }} end))
        end,
    Delivery =
        fun(Value) ->
            (hook_sched_req(Value))#{
                <<"priv">> => #{ <<"schedule-source">> => <<"delivery">> }
            }
        end,
    [
        ?assertMatch({error, #{ <<"status">> := 402 }},
            hb_ao:resolve(Base, Delivery(hb_util:bin(S)), Refuse(S)))
    ||
        S <- [200, 307, 400, 409, 413, 500]
    ],
    ?assertMatch({error, #{ <<"status">> := 403 }},
        hb_ao:resolve(Base, hook_sched_req(<<"ok">>), Refuse(200))),
    ?assertMatch({error, #{ <<"status">> := 403 }},
        hb_ao:resolve(Base, hook_sched_req(<<"redirect">>), Refuse(307))),
    ?assertMatch({error, #{ <<"status">> := 429 }},
        hb_ao:resolve(Base, hook_sched_req(<<"busy">>), Refuse(429))),
    hook_requests().

%% @doc A request parsed from HTTP is `http' whatever else its private keys
%% say, and gives the hook the client's address.
schedule_source_test() ->
    Both =
        #{ <<"priv">> => #{
            <<"http-request">> => #{},
            <<"schedule-source">> => <<"delivery">>,
            <<"from-process">> => <<"p">>,
            <<"ip">> => <<"1.2.3.4">>
        } },
    ?assertEqual(
        #{ <<"source">> => <<"http">>,
            <<"priv">> => #{ <<"ip">> => <<"1.2.3.4">>, <<"request">> => Both } },
        schedule_source(Both, #{})
    ),
    Inner =
        #{ <<"priv">> => #{
            <<"http-request">> => #{ <<"priv">> => #{ <<"ip">> => <<"5.6.7.8">> } }
        } },
    ?assertEqual(
        #{ <<"source">> => <<"http">>,
            <<"priv">> => #{ <<"ip">> => <<"5.6.7.8">>, <<"request">> => Inner } },
        schedule_source(Inner, #{})
    ),
    ?assertEqual(
        #{ <<"source">> => <<"delivery">>, <<"from-process">> => <<"p">> },
        schedule_source(
            #{ <<"priv">> => #{
                <<"schedule-source">> => <<"delivery">>, <<"from-process">> => <<"p">>
            } },
            #{}
        )
    ),
    ?assertEqual(#{ <<"source">> => <<"local">> }, schedule_source(#{}, #{})).

%% @doc An outbox delivery to a process on another scheduler passes the hook
%% here, marked `remote', before this node proxies it, and is not sent when
%% refused. Without following redirects the deliverer is given the location,
%% and its post there passes the hook (`lib_process_delivery'). With gas
%% chains on it is never proxied: the deliverer is given the location, to sign
%% into the push the gas it forwards there.
departing_delivery_hook_test_parallel() ->
    start(),
    RandAddr = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Proc =
        hb_message:commit(
            test_process(<<RandAddr/binary, "?hint=http://test.computer">>),
            #{ <<"priv-wallet">> => hb:wallet() }
        ),
    ProcID = hb_util:human_id(lib_process:process_id(Proc, #{}, #{})),
    Msg =
        hb_message:commit(
            #{ <<"target">> => ProcID, <<"type">> => <<"Message">>, <<"n">> => <<"1">> },
            #{ <<"priv-wallet">> => hb:wallet() }
        ),
    Req = #{
        <<"path">> => <<"schedule">>,
        <<"method">> => <<"POST">>,
        <<"body">> => Msg,
        <<"priv">> => #{
            <<"schedule-source">> => <<"delivery">>,
            <<"from-process">> => <<"sender">>
        }
    },
    Opts =
        (hook_opts(recording_hook(fun(_) -> {error, #{ <<"status">> => 400 }} end)))#{
            <<"scheduler-follow-hints">> => true,
            <<"scheduler-follow-redirects">> => true
        },
    ?assertMatch({error, #{ <<"status">> := 402 }}, hb_ao:resolve(Proc, Req, Opts)),
    ?assertMatch(
        [#{ <<"source">> := <<"delivery">>, <<"remote">> := true,
            <<"from-process">> := <<"sender">>, <<"process">> := ProcID }],
        hook_requests()
    ),
    ?assertMatch({ok, #{ <<"location">> := _ }},
        hb_ao:resolve(Proc, Req, Opts#{ <<"scheduler-follow-redirects">> => false })),
    ?assertEqual([], hook_requests()),
    ?assertMatch({ok, #{ <<"status">> := 307, <<"location">> := _ }},
        hb_ao:resolve(Proc, Req, Opts#{ <<"gas-chain-mode">> => <<"enforce">> })),
    ?assertEqual([], hook_requests()).

%%% HTTP tests

http_init() -> http_init(#{}).
http_init(Opts) ->
    start(),
    Wallet = ar_wallet:new(),
    ExtendedOpts = Opts#{
        <<"priv-wallet">> => Wallet,
        <<"store">> => [
            hb_test_utils:test_store(),
            #{ <<"store-module">> => hb_store_gateway, <<"store">> => [] }
        ]
    },
    Node = hb_http_server:start_node(ExtendedOpts),
    {Node, ExtendedOpts}.

http_post_schedule_sign(Node, Msg, ProcessMsg, Opts) ->
    Base =
        hb_message:commit(
            #{
                <<"path">> => <<"/~scheduler@1.0/schedule">>,
                <<"method">> => <<"POST">>,
                <<"body">> =>
                    hb_message:commit(
                        Msg#{
                            <<"target">> =>
                                hb_util:human_id(hb_message:id(ProcessMsg, all, Opts)),
                            <<"type">> => <<"Message">>
                        },
                        Opts
                    )
            },
            Opts
        ),
    hb_http:post(Node, Base, Opts).

http_get_slot(N, PMsg) ->
    ID = hb_message:id(PMsg, all),
    Wallet = hb:wallet(),
    {ok, _} = hb_http:get(N, hb_message:commit(#{
        <<"path">> => <<"/~scheduler@1.0/slot">>,
        <<"method">> => <<"GET">>,
        <<"target">> => ID
    }, #{ <<"priv-wallet">> => Wallet }), #{}).

http_get_schedule(N, PMsg, From, To) ->
    http_get_schedule(N, PMsg, From, To, <<"application/http">>).

http_get_schedule(N, PMsg, From, To, Format) ->
    ID = hb_message:id(PMsg, all),
    Wallet = hb:wallet(),
    {ok, _} = hb_http:get(N, hb_message:commit(#{
        <<"path">> => <<"/~scheduler@1.0/schedule">>,
        <<"method">> => <<"GET">>,
        <<"target">> => hb_util:human_id(ID),
        <<"from">> => From,
        <<"to">> => To,
        <<"accept">> => Format
    }, #{ <<"priv-wallet">> => Wallet }), #{}).

http_get_schedule_redirect_test_parallel_() ->
    {timeout, 60, fun http_get_schedule_redirect/0}.
http_get_schedule_redirect() ->
    Opts =
        #{
            <<"store">> =>
                [
                    #{ <<"store-module">> => hb_store_fs, <<"name">> => <<"cache-mainnet">> },
                    #{ <<"store-module">> => hb_store_gateway, <<"opts">> => #{} }
                ],
                <<"scheduler-follow-redirects">> => false,
                <<"http-redirects">> => 0
        },
    {N, _Wallet} = http_init(Opts),
    start(),
    ProcID = <<"0syT13r0s0tgPmIed95bJnuSqaD29HQNN8D3ElLSrsc">>,
    Res = hb_http:get(N, <<"/", ProcID/binary, "/schedule">>, Opts),
    % As redirect_from_graphql: the legacynet location record has no nonce,
    % so there is no redirect to give. The GET refuses cleanly with a 404,
    % never a 500. The slot endpoint refuses the same way.
    ?assertMatch({error, #{ <<"status">> := 404 }}, Res),
    ?assertMatch({error, #{ <<"status">> := 404 }},
        hb_http:get(N, <<"/", ProcID/binary, "/slot">>, Opts)).

http_post_schedule_test_parallel_() ->
    {timeout, 60, fun http_post_schedule/0}.
http_post_schedule() ->
    start(),
    {N, Opts} = http_init(),
    PMsg = hb_message:commit(test_process(Opts), Opts),
    Base = hb_message:commit(#{
        <<"path">> => <<"/~scheduler@1.0/schedule">>,
        <<"method">> => <<"POST">>,
        <<"body">> => PMsg
    }, Opts),
    {ok, _Res} = hb_http:post(N, Base, Opts),
    {ok, Res2} =
        http_post_schedule_sign(
            N,
            #{ <<"inner">> => <<"test-message">> },
            PMsg,
            Opts
        ),
    ?assertEqual(<<"test-message">>, hb_ao:get(<<"body/inner">>, Res2, Opts)),
    ?assertMatch({ok, #{ <<"current">> := 1 }}, http_get_slot(N, PMsg)),
    % An ANS-104 item with a literal `body' is scheduled as itself.
    Item =
        hb_message:commit(
            #{
                <<"target">> => hb_message:id(PMsg, all, Opts),
                <<"body">> => <<"test-data">>
            },
            Opts,
            <<"ans104@1.0">>
        ),
    {ok, Res3} =
        hb_http:post(
            N,
            Item#{ <<"path">> => <<"/~scheduler@1.0/schedule">> },
            Opts#{ <<"http-codec">> => <<"ans104@1.0">> }
        ),
    ?assertEqual(
        hb_message:id(Item, signed, Opts),
        hb_message:id(hb_ao:get(<<"body">>, Res3, Opts), signed, Opts)
    ).

http_get_schedule_test_parallel_() ->
	{timeout, 20, fun() ->
		{Node, Opts} = http_init(),
		PMsg = hb_message:commit(test_process(Opts), Opts),
		Base = hb_message:commit(#{
			<<"path">> => <<"/~scheduler@1.0/schedule">>,
			<<"method">> => <<"POST">>,
			<<"body">> => PMsg
		}, Opts),
		MkReq = fun() -> hb_message:commit(#{
			<<"path">> => <<"/~scheduler@1.0/schedule">>,
			<<"method">> => <<"POST">>,
			<<"body">> =>
                hb_message:commit(
                    #{
                        <<"target">> =>
                            hb_util:human_id(
                                hb_message:id(PMsg, all, Opts)
                            ),
                        <<"body">> => <<"test-message">>,
                        <<"type">> => <<"Message">>
                    },
                    Opts
                )
		}, Opts) end,
		{ok, _} = hb_http:post(Node, Base, Opts),
			lists:foreach(
				fun(_) ->
	                {ok, Res} = hb_http:post(Node, MkReq(), Opts),
	                ?event(debug_scheduler_test, {res, Res})
	            end,
					lists:seq(1, 3)
				),
				?assertMatch({ok, #{ <<"current">> := 3 }}, http_get_slot(Node, PMsg)),
				{ok, Schedule} = http_get_schedule(Node, PMsg, 0, 3),
				Assignments = hb_ao:get(<<"assignments">>, Schedule, Opts),
				?assertEqual(
					4, % 4 assignments: a bundle has no unsigned commitments.
					hb_maps:size(hb_private:reset(Assignments), Opts)
				)
			end}.
    

http_get_legacy_schedule_test_parallel_disabled() ->
	    {timeout, 60, fun() ->
	        Target = <<"hGLuIZscb7b_2UBnDE_WoyIJF0sH6BU9u4veyEqE8g4">>,
	        {Node, Opts} = http_init(),
	        {ok, Res} =
	            hb_http:get(Node, <<"/~scheduler@1.0/schedule&target=", Target/binary, "&to=3">>, Opts),
			LoadedRes = hb_cache:ensure_all_loaded(Res, Opts),
	        ?assertMatch(#{ <<"assignments">> := As } when map_size(As) > 0, LoadedRes)
	    end}.

http_get_legacy_slot_test_parallel_disabled() ->
    {timeout, 60, fun() ->
        Target = <<"hGLuIZscb7b_2UBnDE_WoyIJF0sH6BU9u4veyEqE8g4">>,
        {Node, Opts} = http_init(),
        Res = hb_http:get(Node, <<"/~scheduler@1.0/slot&target=", Target/binary>>, Opts),
        ?assertMatch({ok, #{ <<"current">> := Slot }} when Slot > 0, Res)
    end}.

http_get_legacy_schedule_slot_range_test_parallel_disabled() ->
	    {timeout, 60, fun() ->
	        Target = <<"hGLuIZscb7b_2UBnDE_WoyIJF0sH6BU9u4veyEqE8g4">>,
	        {Node, Opts} = http_init(),
	        {ok, Res} = hb_http:get(Node, <<"/~scheduler@1.0/schedule&target=", Target/binary,
	            "&from=0&to=3">>, Opts),
			LoadedRes = hb_cache:ensure_all_loaded(Res, Opts),
	        ?event({res, LoadedRes}),
	        % 4 assignments, +1 for the commitments
	        ?assertMatch(#{ <<"assignments">> := As } when map_size(As) == 5, LoadedRes)
	    end}.

http_get_legacy_schedule_as_aos2_test_parallel_disabled() ->
    {timeout, 60, fun() ->
        Target = <<"hGLuIZscb7b_2UBnDE_WoyIJF0sH6BU9u4veyEqE8g4">>,
        {Node, Opts} = http_init(),
        {ok, Res} =
	            hb_http:get(
	                Node,
	                #{
	                    <<"path">> => <<"/~scheduler@1.0/schedule?target=", Target/binary, "&to=3">>,
	                    <<"accept">> => <<"application/aos-2">>,
	                    <<"method">> => <<"GET">>
	                },
                #{}
            ),
        Decoded = hb_json:decode(hb_ao:get(<<"body">>, Res, Opts)),
        ?assertMatch(#{ <<"edges">> := As } when length(As) > 0, Decoded)
    end}.

http_post_legacy_schedule_test_disabled() ->
    {timeout, 60, fun() ->
        {Node, Opts} = http_init(),
        Target = <<"zrhm4OpfW85UXfLznhdD-kQ7XijXM-s2fAboha0V5GY">>,
        Signed =
            hb_message:commit(
                #{
                    <<"data-protocol">> => <<"ao">>,
                    <<"variant">> => <<"ao.TN.1">>,
                    <<"type">> => <<"Message">>,
                    <<"action">> => <<"ping">>,
                    <<"target">> => Target,
                    <<"test-from">> => hb_util:human_id(hb:address())
                },
                Opts,
                <<"ans104@1.0">>
            ),
        WithMethodAndPath =
            Signed#{
                <<"path">> => <<"/~scheduler@1.0/schedule">>,
                <<"method">> => <<"POST">>
            },
        ?event(debug_downgrade, {signed, Signed}),
        {Status, Res} = hb_http:post(Node, WithMethodAndPath, Opts),
        ?event(debug_downgrade, {status, Status}),
        ?event({res, Res}),
        ?assertMatch(
            {ok, #{ <<"slot">> := Slot }} when Slot > 0,
            {Status, Res}
        )
    end}.

http_get_json_schedule_test_parallel_() ->
	{timeout, 60, fun() ->
		{Node, Opts} = http_init(),
		PMsg = hb_message:commit(test_process(Opts), Opts),
		Base = hb_message:commit(#{
			<<"path">> => <<"/~scheduler@1.0/schedule">>,
			<<"method">> => <<"POST">>,
			<<"body">> => PMsg
		}, Opts),
		{ok, _} = hb_http:post(Node, Base, Opts),
		MkReq = fun() -> hb_message:commit(#{
			<<"path">> => <<"/~scheduler@1.0/schedule">>,
			<<"method">> => <<"POST">>,
			<<"body">> =>
				hb_message:commit(
					#{
						<<"inner">> => <<"test">>,
						<<"target">> => hb_util:human_id(hb_message:id(PMsg, all))
					},
					Opts
				)
			},
			Opts
		) end,
			lists:foreach(
				fun(_) -> {ok, _} = hb_http:post(Node, MkReq(), Opts) end,
					lists:seq(1, 3)
				),
				?assertMatch({ok, #{ <<"current">> := 3 }}, http_get_slot(Node, PMsg)),
				{ok, Schedule} = http_get_schedule(Node, PMsg, 0, 3, <<"application/aos-2">>),
				?event({schedule, Schedule}),
				JSON = hb_ao:get(<<"body">>, Schedule, Opts),
				Assignments = hb_json:decode(JSON),
				?assertEqual(
					4, % +1 for the hashpath
					length(hb_maps:get(<<"edges">>, Assignments))
				)
			end}.

%% @doc A node that reads a schedule from the process's scheduler on another
%% node caches the assignment that the scheduler signed, and not one that
%% another wallet signed, whether the read has the process in its base or
%% has the process's ID and the node has the process in its cache. Its reply
%% over HTTP stops before the assignment that another wallet signed.
http_cache_remote_schedule_test_parallel_() ->
    {timeout, 30, fun http_cache_remote_schedule/0}.
http_cache_remote_schedule() ->
    {SchedNode, SchedOpts} = http_init(),
    {Node, Opts} = http_init(#{ <<"scheduler-async-remote-cache">> => false }),
    {Node2, Opts2} =
        http_init(
            #{
                <<"scheduler-async-remote-cache">> => false,
                <<"hosts-block-internal">> => false
            }
        ),
    PMsg = hb_message:commit(test_process(SchedOpts), SchedOpts),
    ProcID = hb_util:human_id(hb_message:id(PMsg, all, SchedOpts)),
    % The scheduler assigns slot 0, and its store has a slot 1 that another
    % wallet signed.
    {ok, _} =
        hb_ao:resolve(
            PMsg,
            #{
                <<"path">> => <<"schedule">>,
                <<"method">> => <<"POST">>,
                <<"body">> => PMsg
            },
            SchedOpts
        ),
    Forged =
        hb_message:commit(
            #{
                <<"variant">> => <<"ao.N.1">>,
                <<"process">> => ProcID,
                <<"slot">> => 1
            },
            #{ <<"priv-wallet">> => ar_wallet:new() }
        ),
    ok = dev_scheduler_cache:write(ProcID, Forged, SchedOpts),
    % Served as if it were durable, as a dishonest scheduler would serve it.
    ok = dev_scheduler_cache:set_durable(ProcID, 1),
    Location =
        hb_message:commit(
            #{
                <<"type">> => <<"location">>,
                <<"url">> => SchedNode,
                <<"nonce">> => 1,
                <<"time-to-live">> => 60 * 60 * 1000
            },
            SchedOpts
        ),
    {ok, _} = hb_http:post(Node, <<"/~location@1.0/known">>, Location, #{}),
    {ok, _} = hb_http:post(Node2, <<"/~location@1.0/known">>, Location, #{}),
    % A node that blocks internal hosts does not contact the scheduler.
    ?assertThrow(blocked_host, hb_ao:resolve(PMsg, <<"slot">>, Opts)),
    % The read has the process in its base, and the node does not have it.
    % The read allows internal hosts, as `Node2' does.
    {ok, _} =
        hb_ao:resolve(
            PMsg,
            #{
                <<"path">> => <<"schedule">>,
                <<"method">> => <<"GET">>,
                <<"from">> => 0,
                <<"to">> => 1
            },
            Opts#{ <<"hosts-block-internal">> => false }
        ),
    ?assertMatch({ok, _}, dev_scheduler_cache:read(ProcID, 0, Opts)),
    ?assertEqual(not_found, dev_scheduler_cache:read(ProcID, 1, Opts)),
    % The read has the process's ID, and the node has the process.
    {ok, _} = hb_cache:write(PMsg, Opts2),
    {ok, Schedule} = http_get_schedule(Node2, PMsg, 0, 1),
    % The reply stops before slot 1, and says that the schedule continues.
    ?assertEqual(
        {[<<"0">>], true},
        {
            hb_maps:keys(
                hb_private:reset(
                    hb_ao:get(<<"assignments">>, Schedule, Opts2)
                )
            ),
            hb_ao:get(<<"continues">>, Schedule, Opts2)
        }
    ),
    ?assertMatch({ok, _}, dev_scheduler_cache:read(ProcID, 0, Opts2)),
    ?assertEqual(not_found, dev_scheduler_cache:read(ProcID, 1, Opts2)).

%% @doc As `http_cache_remote_schedule', with the scheduler signing under an
%% Ed25519 key of its own (`scheduler-key-type'), which the process names: a
%% replica takes the assignments that key signed, and stops at one another
%% Ed25519 key signed.
http_cache_remote_ed25519_schedule_test_parallel_() ->
    {timeout, 30, fun http_cache_remote_ed25519_schedule/0}.
http_cache_remote_ed25519_schedule() ->
    SchedWallet = ar_wallet:new(?EDDSA_KEY_TYPE),
    SchedAddr = hb_util:human_id(ar_wallet:to_address(SchedWallet)),
    {SchedNode, SchedOpts} =
        http_init(#{
            <<"identities">> =>
                #{ <<"scheduler">> => #{ <<"priv-wallet">> => SchedWallet } },
            <<"scheduler-default-commitment-spec">> => <<"ans104@1.0">>
        }),
    {Node2, Opts2} =
        http_init(
            #{
                <<"scheduler-async-remote-cache">> => false,
                <<"hosts-block-internal">> => false
            }
        ),
    PMsg = hb_message:commit(test_process(SchedAddr), SchedOpts),
    ProcID = hb_util:human_id(hb_message:id(PMsg, all, SchedOpts)),
    {ok, _} =
        hb_ao:resolve(
            PMsg,
            #{
                <<"path">> => <<"schedule">>,
                <<"method">> => <<"POST">>,
                <<"body">> => PMsg
            },
            SchedOpts
        ),
    {ok, Assignment} = dev_scheduler_cache:read(ProcID, 0, SchedOpts),
    ?assertEqual([?EDDSA_SIGN_TYPE],
        [ T || #{ <<"type">> := T } <- hb_maps:values(
            hb_maps:get(<<"commitments">>, Assignment, #{}, SchedOpts), SchedOpts),
            T =/= <<"unsigned-sha256">>, T =/= <<"hmac-sha256">> ]),
    Forged =
        hb_message:commit(
            #{
                <<"variant">> => <<"ao.N.1">>,
                <<"process">> => ProcID,
                <<"slot">> => 1
            },
            #{ <<"priv-wallet">> => ar_wallet:new(?EDDSA_KEY_TYPE) },
            <<"ans104@1.0">>
        ),
    ok = dev_scheduler_cache:write(ProcID, Forged, SchedOpts),
    ok = dev_scheduler_cache:set_durable(ProcID, 1),
    % The scheduler key's own location record, signed by it.
    Location =
        hb_message:commit(
            #{
                <<"type">> => <<"location">>,
                <<"url">> => SchedNode,
                <<"nonce">> => 1,
                <<"time-to-live">> => 60 * 60 * 1000
            },
            #{ <<"priv-wallet">> => SchedWallet },
            <<"ans104@1.0">>
        ),
    {ok, _} = hb_http:post(Node2, <<"/~location@1.0/known">>, Location, #{}),
    {ok, _} = hb_cache:write(PMsg, Opts2),
    {ok, Schedule} = http_get_schedule(Node2, PMsg, 0, 1),
    ?assertEqual(
        {[<<"0">>], true},
        {
            hb_maps:keys(
                hb_private:reset(
                    hb_ao:get(<<"assignments">>, Schedule, Opts2)
                )
            ),
            hb_ao:get(<<"continues">>, Schedule, Opts2)
        }
    ),
    ?assertMatch({ok, _}, dev_scheduler_cache:read(ProcID, 0, Opts2)),
    ?assertEqual(not_found, dev_scheduler_cache:read(ProcID, 1, Opts2)).

%%% Benchmarks

single_resolution(Opts) ->
    start(),
    Wallet = hb_opts:get(priv_wallet, hb:wallet(), Opts),
    SignedOpts = Opts#{ <<"priv-wallet">> => Wallet },
    BenchTime =
        case hb_opts:get(scheduling_mode, local_confirmation, SignedOpts) of
            aggressive -> 1.0;
            _ -> 2.0
        end,
    Base = hb_message:commit(test_process(SignedOpts), SignedOpts),
    ?event({benchmark_start, ?MODULE}),
    Iterations = hb_test_utils:benchmark(
        fun(_) ->
            % Each a new signed message: one is assigned at most once.
            MsgToSchedule = hb_message:commit(#{
                <<"type">> => <<"Message">>,
                <<"test-key">> => <<"test-val">>
            }, SignedOpts),
            MsgX = #{
                <<"path">> => <<"schedule">>,
                <<"method">> => <<"POST">>,
                <<"body">> => MsgToSchedule
            },
            ?assertMatch({ok, _}, hb_ao:resolve(Base, MsgX, SignedOpts)),
            case hb_opts:get(scheduling_mode, local_confirmation, SignedOpts) of
                aggressive -> timer:sleep(50);
                _ -> ok
            end
        end,
        BenchTime
    ),
    ?event(benchmark, {scheduled, Iterations}),
    Res = #{
        <<"path">> => <<"slot">>,
        <<"method">> => <<"GET">>,
        <<"process">> => hb_util:human_id(hb_message:id(Base, all, SignedOpts))
    },
    ?assertMatch({ok, #{ <<"current">> := CurrentSlot }}
            when CurrentSlot == Iterations - 1,
        hb_ao:resolve(Base, Res, SignedOpts)),
    ?event(bench, {res, Iterations - 1}),
    hb_test_utils:benchmark_print(
        <<"Scheduled through AO-Core:">>,
        <<"messages">>,
        Iterations,
        BenchTime
    ),
    ?assert(Iterations > 3).

many_clients(Opts) ->
    BenchTime = 0.25,
    Processes = hb_opts:get(workers, 25, Opts),
    % Every worker's write must be accepted: this measures scheduling, not the
    % node's write bound.
    {Node, HTTPOpts} =
        http_init(Opts#{ <<"max-writes-in-flight">> => Processes }),
    PMsg = hb_message:commit(test_process(HTTPOpts), HTTPOpts),
    % Each a new signed message: one is assigned at most once.
    MkBase = fun() -> hb_message:commit(#{
        <<"path">> => <<"/~scheduler@1.0/schedule">>,
        <<"method">> => <<"POST">>,
        <<"process">> => PMsg,
        <<"body">> => hb_message:commit(#{ <<"inner">> => <<"test">> }, HTTPOpts)
    }, HTTPOpts) end,
    {ok, _} = hb_http:post(Node, MkBase(), HTTPOpts),
    Iterations = hb_test_utils:benchmark(
        fun(X) ->
            {ok, _} = hb_http:post(Node, MkBase(), HTTPOpts),
            ?event(bench, {iteration, X, self()})
        end,
        BenchTime,
        Processes
    ),
    ?event({iterations, Iterations}),
    hb_format:eunit_print(
        "Scheduled ~p messages with ~p workers through HTTP in ~ps (~.2f msg/s)",
        [Iterations, Processes, BenchTime, Iterations / BenchTime]
    ),
    {ok, Res} = http_get_slot(Node, PMsg),
    ?event(bench, {res, Res}),
    ?assert(Iterations > 10).

benchmark_suite_test_parallel_() ->
    Bench = [
        {benchmark, "benchmark", fun single_resolution/1},
        {multihttp_benchmark, "multihttp_benchmark", fun many_clients/1}
    ],
    {serial, hb_test_utils:suite_with_opts(Bench, benchmark_suite())}.

benchmark_suite() ->
    [
        #{
            name => fs,
            requires => [hb_store_fs],
            parallel => false,
            timeout => 30,
            opts => #{
                <<"store">> => hb_test_utils:test_store(hb_store_fs),
                <<"scheduling-mode">> => local_confirmation,
                <<"port">> => 0
            },
            desc => <<"FS store, local conf.">>
        },
        #{
            name => fs_aggressive,
            requires => [hb_store_fs],
            parallel => false,
            timeout => 30,
            opts => #{
                <<"store">> => hb_test_utils:test_store(hb_store_fs),
                <<"scheduling-mode">> => aggressive,
                <<"scheduler-default-commitment-spec">> => <<"httpsig@1.0">>,
                <<"port">> => 0
            },
            desc => <<"FS store, aggressive conf.">>
        },
        #{
            name => rocksdb,
            requires => [hb_store_rocksdb],
            parallel => false,
            timeout => 30,
            opts => #{
                <<"store">> => hb_test_utils:test_store(hb_store_rocksdb),
                <<"scheduling-mode">> => local_confirmation,
                <<"port">> => 0
            },
            desc => <<"RocksDB store, local conf.">>
        },
        #{
            name => rocksdb_aggressive,
            requires => [hb_store_rocksdb],
            parallel => false,
            timeout => 30,
            opts => #{
                <<"store">> => hb_test_utils:test_store(hb_store_rocksdb),
                <<"scheduling-mode">> => aggressive,
                <<"scheduler-default-commitment-spec">> => <<"httpsig@1.0">>,
                <<"port">> => 0
            },
            desc => <<"RocksDB store, aggressive conf.">>
        },
        #{
            name => rocksdb_extreme_aggressive_h3,
            requires => [http3],
            parallel => false,
            timeout => 30,
            opts => #{
                <<"store">> => hb_test_utils:test_store(hb_store_rocksdb),
                <<"scheduling-mode">> => aggressive,
                <<"scheduler-default-commitment-spec">> => <<"httpsig@1.0">>,
                <<"protocol">> => http3,
                <<"workers">> => 100
            },
            desc => <<"100xRocksDB store, aggressive conf, http/3.">>
        }
    ].

%% @doc A process definition POSTed to the scheduler is committed to the
%% scheduler's store before the POST is answered.
spawn_is_flushed_before_answer_test() ->
    start(),
    Wallet = hb:wallet(),
    Sched = (hb_test_utils:test_store(hb_store_lmdb, <<"spawn-flush">>))#{
        <<"flush-every">> => 0, <<"batch-size">> => 1000000 },
    Main = hb_test_utils:test_store(hb_store_lmdb, <<"spawn-flush-main">>),
    Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Main],
              <<"scheduler-store">> => [Sched] },
    ok = hb_store:start([Sched, Main], #{}, Opts),
    Base = hb_message:commit(test_process(Opts), Opts),
    {ok, _} = hb_ao:resolve(Base, #{ <<"method">> => <<"POST">>,
        <<"path">> => <<"schedule">>, <<"body">> => Base }, Opts),
    #{ <<"db">> := DB } = hb_store:find(Sched),
    ?assertEqual(0, elmdb:overlay_count(DB)).

%% @doc A node whose store list came from a JSON config (store modules as
%% binaries, no `ao-types') spawns a process and schedules to it, answering
%% each request instead of crashing the scheduler and leaving the client
%% waiting.
spawn_with_json_store_config_test_() ->
    {timeout, 60, fun() ->
        start(),
        Wallet = hb:wallet(),
        Dir = fun(T) -> maps:get(<<"name">>, hb_test_utils:test_store(hb_store_lmdb, T)) end,
        Json = iolist_to_binary([
            <<"{\"store\":[{\"store-module\":\"hb_store_lmdb\",\"name\":\"">>,
            Dir(<<"json-main">>),
            <<"\"}],\"scheduler-store\":[{\"store-module\":\"hb_store_lmdb\",\"name\":\"">>,
            Dir(<<"json-sched">>), <<"\"}]}">>]),
        Config = hb_json:decode(Json),
        ?assertMatch([#{ <<"store-module">> := <<"hb_store_lmdb">> }],
                     maps:get(<<"store">>, Config)),
        Opts = Config#{ <<"priv-wallet">> => Wallet },
        Base = hb_message:commit(test_process(Opts), Opts),
        Self = self(),
        Run =
            fun(Tag, F) ->
                spawn(fun() -> Self ! {Tag, catch F()} end),
                receive {Tag, R} -> R after 20000 -> {Tag, timeout} end
            end,
        ?assertMatch({ok, _},
            Run(spawn_post, fun() ->
                hb_ao:resolve(Base, #{ <<"method">> => <<"POST">>,
                    <<"path">> => <<"schedule">>, <<"body">> => Base }, Opts)
            end)),
        Msg = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"test-key">> => <<"v">> }, Opts),
        ?assertMatch({ok, _},
            Run(schedule, fun() ->
                hb_ao:resolve(Base, #{ <<"method">> => <<"POST">>,
                    <<"path">> => <<"schedule">>, <<"body">> => Msg }, Opts)
            end))
    end}.

%% @doc At the disk budget's hard mark a new message is refused with a 503
%% and nothing is written; once there is room it is scheduled.
disk_full_refuses_new_messages_test_() ->
    {timeout, 60, fun() ->
        start(),
        Wallet = hb:wallet(),
        Sched = hb_test_utils:test_store(hb_store_lmdb, <<"disk-full-sched">>),
        Main = hb_test_utils:test_store(hb_store_lmdb, <<"disk-full-main">>),
        Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Main],
                  <<"scheduler-store">> => [Sched] },
        ok = hb_store:start([Sched, Main], #{}, Opts),
        Base = hb_message:commit(test_process(Opts), Opts),
        Post = fun(M) ->
            hb_ao:resolve(Base, #{ <<"method">> => <<"POST">>,
                <<"path">> => <<"schedule">>, <<"body">> => M }, Opts)
        end,
        ?assertMatch({ok, _}, Post(Base)),
        Msg = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => <<"1">> }, Opts),
        ProcID = hb_util:human_id(hb_message:id(Base, all, Opts)),
        try
            hb_store_budget:override(hard),
            ?assertMatch({error, #{ <<"status">> := 503, <<"retry-after">> := 30 }}, Post(Msg)),
            ?assertEqual(not_found, dev_scheduler_cache:read(ProcID, 1, Opts))
        after
            hb_store_budget:override(undefined)
        end,
        ?assertMatch({ok, _}, Post(Msg))
    end}.

%% @doc Nothing is computed from, or served for, a slot whose assignment is
%% written but not durable. Here the batch's flush fails, as a crash between
%% the write and the flush would leave it: slot 1 is in the store, readable,
%% but only slot 0 is given to compute or served as the schedule.
undurable_slot_not_computed_or_served_test_() ->
    {timeout, 90, fun() ->
        start(),
        Wallet = hb:wallet(),
        Inner = (hb_test_utils:test_store(hb_store_lmdb, <<"durable-slots">>))#{
            <<"capacity">> => 1 bsl 30 },
        Store = hb_store_offsite_journal:wrap(Inner,
            #{ <<"path">> => <<(maps:get(<<"name">>, Inner))/binary, "-export">> }),
        Opts = #{ <<"priv-wallet">> => Wallet, <<"store">> => [Store],
                  <<"scheduling-mode">> => local_confirmation,
                  <<"scheduler-lookahead">> => false },
        ok = hb_store:start([Store], #{}, Opts),
        Proc = hb_message:commit(test_process(Opts), Opts),
        ProcID = hb_util:human_id(hb_message:id(Proc, all, Opts)),
        Server = dev_scheduler_server:start(ProcID, Proc, Opts),
        M1 = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 1 }, Opts),
        M2 = hb_message:commit(#{ <<"type">> => <<"Message">>, <<"n">> => 2 }, Opts),
        _ = dev_scheduler_server:schedule(Server, M1),
        Ref = monitor(process, Server),
        erlang:suspend_process(Server),
        Server ! {schedule, M2, self(), erlang:system_time(millisecond) + 10000},
        persistent_term:put({hb_store_offsite_journal, fail_sync}, true),
        try
            erlang:resume_process(Server),
            receive {'DOWN', Ref, _, _, _} -> ok after 10000 -> error(server_alive) end
        after
            persistent_term:erase({hb_store_offsite_journal, fail_sync})
        end,
        % The assignment of slot 1 was written: the window is real.
        ?assertMatch({ok, _}, dev_scheduler_cache:read(ProcID, 1, Opts)),
        ?assertMatch({ok, _, _},
            check_lookahead_and_local_cache(undefined, ProcID, 0, Opts)),
        ?assertEqual(not_found,
            check_lookahead_and_local_cache(undefined, ProcID, 1, Opts)),
        {Served, _} = get_local_assignments(ProcID, 0, undefined, Opts),
        ?assertEqual([0],
            [ hb_util:int(hb_ao:get(<<"slot">>, A, Opts)) || A <- Served ])
    end}.

%% @doc A page that reaches a slot this node holds but cannot read now ends
%% there and says the schedule continues; only a page with nothing before that
%% slot is a 503. The slots already read are never thrown away.
unreadable_slot_ends_page_test() ->
    Store = hb_test_utils:test_store(hb_store_fs, <<"unreadable-page">>),
    Opts = #{ <<"store">> => [Store], <<"scheduler-store">> => [Store] },
    hb_store:start(Store),
    ProcID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    % Slot 2 is gone: held at or below the head, and unreadable.
    [ ok = dev_scheduler_cache:write(ProcID,
            #{ <<"variant">> => <<"ao.N.1">>, <<"process">> => ProcID,
               <<"slot">> => S, <<"hash-chain">> => integer_to_binary(S) }, Opts)
      || S <- [0, 1, 3, 4] ],
    {ok, Page} = generate_local_schedule(<<"application/http">>, ProcID, 0, 4, Opts),
    ?assertEqual(true, hb_util:atom(hb_ao:get(<<"continues">>, Page, Opts))),
    ?assertEqual([0, 1], lists:sort([ hb_util:int(K) ||
        K <- hb_maps:keys(hb_private:reset(hb_ao:get(<<"assignments">>, Page, Opts))) ])),
    ?assertMatch({error, #{ <<"status">> := 503 }},
        generate_local_schedule(<<"application/http">>, ProcID, 2, 4, Opts)),
    % Past the gap, a page is whole again.
    {ok, Tail} = generate_local_schedule(<<"application/http">>, ProcID, 3, 4, Opts),
    ?assertEqual(false, hb_util:atom(hb_ao:get(<<"continues">>, Tail, Opts))).
