

-module(ecomet_subscription_query).

-include("ecomet.hrl").
-include("ecomet_subscription.hrl").

-define(CALL_TIMEOUT, infinity).
-define(S_INDEX,ecomet_subscriptions_index).
-define(S_GLOBAL, ecomet_subscriptions_global).
-define(GLOBAL_SNAPSHOT_VERSION, {snapshot, version}).
-define(GLOBAL_SNAPSHOT_DATA, {snapshot, data}).

%%=================================================================
%%        API
%%=================================================================
-export([
  subscribe/1,
  unsubscribe/2
]).

%%=================================================================
%%        Transaction API
%%=================================================================
-export([
  find/2
]).

%%=================================================================
%%        Global index sync API
%%=================================================================
-export([
  global_snapshot_version/0,
  global_snapshot_data/0
]).

%%=================================================================
%%        OTP API
%%=================================================================
-export([
  start_link/0,
  init/1,
  handle_call/3,
  handle_cast/2,
  handle_info/2,
  terminate/2,
  code_change/3
]).

-record(state,{
  queries,
  key2ref,
  clients
}).

-record(query,{
  key,
  count,
  index
}).

-record(client,{
  monitor_ref,
  subs
}).

-record(index,{
  tag,
  '&',
  '!',
  db
}).

-record(batch,{
  state,
  init,
  destroy,
  operations,
  subscribes
}).

-define(key(S),#query_id{
  dbs = S#subscribe.dbs,
  fields = S#subscribe.deps,
  conditions = S#subscribe.conditions
}).

%%=================================================================
%%        API
%%=================================================================
subscribe(Subscription=#subscribe{ })->
  case whereis(?MODULE) of
    PID when is_pid(PID) ->
      gen_server:call(?MODULE, Subscription, ?CALL_TIMEOUT);
    _->
      throw(subscriptions_off)
  end.

unsubscribe(Client, SubsID)->
  gen_server:cast(?MODULE, {unsubscribe, Client, SubsID}),
  ok.

%%=================================================================
%%        Global index sync API
%%=================================================================
global_snapshot_version()->
  [{_, Version}] = ets:lookup(?S_GLOBAL, ?GLOBAL_SNAPSHOT_VERSION),
  Version.

global_snapshot_data()->
  [{_, Snapshot}] = ets:lookup(?S_GLOBAL, ?GLOBAL_SNAPSHOT_DATA),
  Snapshot.

%%=================================================================
%%        Transaction API
%%=================================================================
find(
    #{
      action := create,
      db := DB,
      tags := Tags
    },
    Global
)->
  case Global of
    ?EMPTY_SET->
      #{};
    Global->
      IndexDBs = index_dbs( DB ),
      light_search(Global, IndexDBs, Tags)
  end;

find(
    #{
      action := update,
      db := DB,
      tags := {TAdd, TOld, TDel}
    },
    Global
)->
  % Run the search of query subscriptions
  case Global of
    ?EMPTY_SET->
      #{};
    Global->
      TNewMask = ?SET_OR( TAdd, TOld ),
      TOldMask = ?SET_OR( TDel, TOld ),
      TMask = ?SET_OR( TNewMask, TDel ),
      IndexDBs = index_dbs( DB ),
      search(Global, IndexDBs, TMask, TNewMask, TOldMask)
  end.

index_dbs(DB)->
  Tags = ecomet_schema:get_db_tags( DB ),
  ordsets:from_list([DB|Tags]).

light_search(Global, IndexDBs, Mask )->
  case ?SET_AND(Mask,Global) of
    ?EMPTY_SET ->
      #{};
    XTags->
      ?SET_FOLD(
        fun(Tag, Acc)->
          case ets:lookup(?S_INDEX,{tag,Tag}) of
            [{_,Indexes}]->
              maps:fold(
                fun(#index{'&' = And,'!' = Not, db = DBs}, Queries, TagAcc)->
                  case bitmap_search(Mask, And, Not) of
                    true ->
                      IsDB = DBs=:='*' orelse (ordsets:intersection( IndexDBs, DBs ) =/= []),
                      if
                        IsDB ->
                          maps:merge(TagAcc, Queries);
                        true->
                          TagAcc
                      end;
                    false ->
                      TagAcc
                  end
                end,
                Acc,
                Indexes
              );
            []->
              Acc
          end
        end,
        _Acc = #{},
        XTags
      )
  end.

search(Global, IndexDBs, TMask, TNewMask, TOldMask)->
  case ?SET_AND(TMask,Global) of
    ?EMPTY_SET ->
      #{};
    XTags->
      ?SET_FOLD(
        fun(Tag, Acc)->
          case ets:lookup(?S_INDEX,{tag,Tag}) of
            [{_,Indexes}]->
              maps:fold(
                fun(#index{'&' = And,'!' = Not, db = DBs}, Queries, TagAcc)->
                  case bitmap_search(TMask, TOldMask, TNewMask, And, Not) of
                    true ->
                      IsDB = DBs =:= '*' orelse (ordsets:intersection( IndexDBs, DBs ) =/= []),
                      if
                        IsDB ->
                          maps:merge( TagAcc, Queries );
                        true ->
                          TagAcc
                      end;
                    false ->
                      TagAcc
                  end
                end,
                Acc,
                Indexes
              );
            []->
               Acc
          end
        end,
        _Acc = #{},
        XTags
      )
  end.

bitmap_search(Mask, And, Not) ->
  case ?SET_IS_SUBSET( And, Mask ) of
    true->
      ?SET_IS_DISJOINT(Mask, Not);
    _->
      false
  end.

bitmap_search(Mask, TOldMask, TNewMask, And, Not) ->
  case ?SET_IS_SUBSET( And, Mask ) of
    true->
      case ?SET_IS_DISJOINT(Mask, Not) of
        true -> true;
        _ when TOldMask =:= ?EMPTY_SET ; TNewMask =:= ?EMPTY_SET ->
          % The object is either created or deleted
          false;
        _ ->
          case ?SET_IS_DISJOINT(TOldMask, Not) of
            true ->
              % The previous object satisfied to the NOT
              true;
            _ ->
              % The previous object didn't satisfy to the NOT
              case ?SET_IS_DISJOINT(TNewMask, Not) of
                true ->
                  % The actual object satisfies
                  true;
                _ ->
                  % The actual object don't satisfy also
                  false
              end
          end
      end;
    _-> false
  end.

%%=================================================================
%%        OTP
%%=================================================================
start_link()->
  gen_server:start_link({local,?MODULE}, ?MODULE, [], [{spawn_opt,[{message_queue_data, off_heap}]}]).


init([]) ->

  % Prepare the storage for index
  ets:new(?S_INDEX,[
    named_table,
    protected,
    set,
    {read_concurrency, true},
    {write_concurrency,true}
  ]),

  ets:new(?S_GLOBAL,[
    named_table,
    protected,
    ordered_set,
    {read_concurrency, true},
    {write_concurrency,true}
  ]),

  ets:insert(?S_GLOBAL, [
    {?GLOBAL_SNAPSHOT_VERSION, 0},
    {?GLOBAL_SNAPSHOT_DATA, {0,?EMPTY_SET}}
  ]),

  {ok, #state{
    queries = #{},
    key2ref = #{},
    clients = #{}
  }}.

%%===================================================================
%% OTP generic server callbacks
%%===================================================================
handle_call(#subscribe{} = Subscription, From, State0) ->
  % The request is confirmed as soon as it is received, errors are only logged
  gen_server:reply(From, ok),
  Requests = receive_requests([{subscribe, Subscription}]),
  State = handle_requests(Requests, State0),
  {noreply, State};
handle_call(Request, From, State) ->
  ?LOGWARNING("unexpected call request ~p from ~p", [Request, From]),
  {reply, ok, State}.

handle_cast({unsubscribe, Client, SubsID}, State0) ->
  Requests = receive_requests([{unsubscribe, Client, SubsID}]),
  State = handle_requests(Requests, State0),
  {noreply, State};

handle_cast(Request,State) ->
  ?LOGWARNING("unexpected cast request ~p", [Request]),
  {noreply, State}.

handle_info({'DOWN', _Ref, process, Client, _Reason}, State0) ->
  Requests = receive_requests([{down, Client}]),
  State = handle_requests(Requests, State0),
  {noreply, State};

handle_info(Info, State) ->
  ?LOGWARNING("unexpected info event ~p", [Info]),
  {noreply, State}.

terminate(_Reason, _State) ->
  ok.

code_change(_OldVsn, State, _Extra) ->
  {ok, State}.


%-------------------------------------------------------------------
%  Requests batch
%-------------------------------------------------------------------
receive_requests(Acc)->
  % Pick up all the pending requests to handle them as a group
  receive
    {'$gen_call', From, #subscribe{} = Subscription}->
      gen_server:reply(From, ok),
      receive_requests([{subscribe, Subscription}|Acc]);
    {'$gen_cast', {unsubscribe, Client, SubsID}}->
      receive_requests([{unsubscribe, Client, SubsID}|Acc]);
    {'DOWN', _Ref, process, Client, _Reason}->
      receive_requests([{down, Client}|Acc])
  after 0->
    lists:reverse(Acc)
  end.

handle_requests(Requests, State0)->
  try
    TS0 = erlang:system_time(millisecond),
    ?LOGINFO("DEBUG: requests ~p",[length(Requests)]),
    State = apply_requests(Requests, State0),
    ?LOGINFO("DEBUG: duration: ~p, requests ~p",[erlang:system_time(millisecond) - TS0, length(Requests)]),
    State
  catch
    _:E:S->
      ?LOGERROR("subscription requests error: ~p, stack ~p",[E,S]),
      global_reset_update(),
      State0
  end.

apply_requests(Requests, State)->

  Batch0 = #batch{
    state = State,
    init = #{},
    destroy = #{},
    operations = [],
    subscribes = []
  },

  Batch =
    lists:foldl(
      fun(Request, Acc)->
        apply_request(Request, Acc)
      end,
      Batch0,
      Requests
    ),

  commit(Batch).

apply_request({subscribe, Subscription}, Batch)->
  add_subscription(Subscription, Batch);
apply_request({unsubscribe, ClientID, SubsID}, Batch)->
  remove_subscription(ClientID, SubsID, Batch);
apply_request({down, ClientID}, Batch)->
  destroy_client(ClientID, Batch).

commit(
    #batch{
      state = State0 = #state{
        queries = Queries0
      },
      init = Init,
      destroy = Destroy,
      operations = Operations0,
      subscribes = Subscribes
    }
)->

  % Index the new queries, remove the destroyed ones
  Adds =
    maps:fold(
      fun(Ref, _Subscription, Acc)->
        #query{
          index = Index
        } = maps:get(Ref, Queries0),
        [{Ref, Index}|Acc]
      end,
      [],
      Init
    ),
  Removes = [{Ref, Index} || {Ref, #query{index = Index}} <- maps:to_list(Destroy)],

  update_index(Adds, Removes),
  global_update(),

  % Prepare the initial sets of the new queries
  {InitSets, Failed} = init_queries(Init),

  % Rollback the queries failed to initialize
  State = rollback_queries(Failed, State0, Subscribes),

  % Update the workers
  #state{
    queries = Queries
  } = State,
  Operations = commit_operations(lists:reverse(Operations0), InitSets, Queries, Destroy),
  ecomet_subscription_object:update_queries(Operations),

  State.

init_queries(Init)->
  maps:fold(
    fun(Ref, #subscribe{ dbs = DBs, conditions = Conditions }, {SetsAcc, FailedAcc})->
      try
        InitSet = ecomet_query:system(DBs, rs, Conditions),
        {SetsAcc#{ Ref => InitSet }, FailedAcc}
      catch
        _:E:S->
          ?LOGERROR("init query error: ~p, stack ~p",[E,S]),
          {SetsAcc, [{Ref, E}|FailedAcc]}
      end
    end,
    {#{}, []},
    Init
  ).

rollback_queries([], State, _Subscribes)->
  State;
rollback_queries(
    Failed,
    State0 = #state{
      queries = Queries0,
      key2ref = Key2Ref0
    },
    Subscribes
)->

  FailedQueries = [{Ref, maps:get(Ref, Queries0)} || {Ref, _Error} <- Failed],

  update_index([], [{Ref, Index} || {Ref, #query{index = Index}} <- FailedQueries]),
  global_update(),

  Queries = maps:without([Ref || {Ref, _Query} <- FailedQueries], Queries0),
  Key2Ref = maps:without([Key || {_Ref, #query{key = Key}} <- FailedQueries], Key2Ref0),

  State1 = State0#state{
    queries = Queries,
    key2ref = Key2Ref
  },

  % Remove the failed subscriptions from the clients
  FailedRefs = maps:from_list(Failed),
  lists:foldl(
    fun({Ref, #subscribe{client = ClientID, id = SubsID}}, Acc)->
      case maps:is_key(Ref, FailedRefs) of
        true ->
          rollback_client(ClientID, SubsID, Ref, Acc);
        _->
          Acc
      end
    end,
    State1,
    Subscribes
  ).

rollback_client(
    ClientID,
    SubsID,
    Ref,
    State = #state{
      clients = Clients
    }
)->
  % The subscription could be replaced within the batch
  case sub2ref(ClientID, SubsID, Clients) of
    Ref ->
      remove_client(ClientID, SubsID, State);
    _->
      State
  end.

commit_operations(Operations, InitSets, Queries, Destroy)->
  % Skip the operations on the queries that are not initialized:
  % created and destroyed within the batch or failed to initialize
  IsQuery =
    fun(Ref)->
      maps:is_key(Ref, Queries) orelse maps:is_key(Ref, Destroy)
    end,
  lists:filtermap(
    fun
      ({init_query, Ref, Subscription})->
        case InitSets of
          #{Ref := InitSet}->
            {true, {init_query, Ref, Subscription, InitSet}};
          _->
            false
        end;
      ({add_query_client, Ref, _Subscription})->
        IsQuery(Ref);
      ({remove_query_client, Ref, _ClientID, _SubsID})->
        IsQuery(Ref);
      ({destroy_query_client, ClientID, Refs0})->
        case [Ref || Ref <- Refs0, IsQuery(Ref)] of
          []->
            false;
          Refs->
            {true, {destroy_query_client, ClientID, Refs}}
        end
    end,
    Operations
  ).

%-------------------------------------------------------------------
%  Add new subscription
%-------------------------------------------------------------------
add_subscription(
    Subscription = #subscribe{
      client = ClientID,
      id = SubsID
    },
    Batch0 = #batch{
      state = #state{
        clients = Clients
      },
      subscribes = Subscribes
    }
)->
  try
    case Clients of
      #{
        ClientID := #client{
          subs = #{
            SubsID := _
          }
        }
      } ->
        throw({not_unique_subscription, SubsID});
      _->
        ok
    end,

    {Ref, Batch = #batch{
      state = State
    }} = add_query_client(Subscription, Batch0),

    Batch#batch{
      state = add_client(Ref, Subscription, State),
      subscribes = [{Ref, Subscription}|Subscribes]
    }
  catch
    _:E:S->
      ?LOGERROR("add query subscription error: ~p, stack ~p",[E,S]),
      Batch0
  end.

remove_subscription(
    ClientID,
    SubsID,
    Batch0 = #batch{
      state = #state{
        clients = Clients
      }
    }
)->

  Ref = sub2ref(ClientID, SubsID, Clients),
  if
    is_reference( Ref ) ->
      Batch = #batch{
        state = State,
        operations = Operations
      } = remove_query_clients(Ref, 1, Batch0),

      Batch#batch{
        state = remove_client(ClientID, SubsID, State),
        operations = [{remove_query_client, Ref, ClientID, SubsID}|Operations]
      };
    true ->
      Batch0
  end.

add_query_client(
    Subscription,
    Batch = #batch{
      state = #state{
        key2ref = Key2Ref
      }
    }
)->
  Key = ?key(Subscription),
  case Key2Ref of
    #{Key := Ref} ->
      {Ref, add_query_client(Ref, Subscription, Batch)};
    _->
      init_query(Key, Subscription, Batch)
  end.

add_query_client(
    Ref,
    Subscription,
    Batch = #batch{
      state = State0 = #state{
        queries = Queries0
      },
      operations = Operations
    }
)->

  % Add new subscription to the existing query
  Query0 = #query{
    count = Count0
  } = maps:get(Ref, Queries0),

  Query = Query0#query{
    count = Count0 + 1
  },
  Queries = Queries0#{
    Ref => Query
  },

  Batch#batch{
    state = State0#state{
      queries = Queries
    },
    operations = [{add_query_client, Ref, Subscription}|Operations]
  }.

init_query(
    Key,
    Subscription0 = #subscribe{
      conditions = Conditions0,
      dbs = DBs
    },
    Batch = #batch{
      state = State0 = #state{
        key2ref = Key2Ref0,
        queries = Queries0
      },
      init = Init,
      operations = Operations
    }
)->
  %-------Create new query---------------------
  Ref = make_ref(),

  Conditions = compile_conditions( Conditions0 ),

  % Prepare query index
  Tags = ecomet_resultset:subscription_prepare( Conditions ),
  IndexDBs =
    if
      is_list( DBs )-> ordsets:from_list(DBs);
      true -> DBs
    end,
  Index = compile_index( Tags, IndexDBs ),

  Subscription = Subscription0#subscribe{
    conditions = Conditions
  },

  Query = #query{
    key = Key,
    count = 1,
    index = Index
  },

  Queries = Queries0#{
    Ref => Query
  },

  Key2Ref = Key2Ref0#{
    Key => Ref
  },

  {Ref, Batch#batch{
    state = State0#state{
      key2ref = Key2Ref,
      queries = Queries
    },
    init = Init#{
      Ref => Subscription0
    },
    operations = [{init_query, Ref, Subscription}|Operations]
  }}.

remove_query_clients(
    Ref,
    RefCount,
    Batch = #batch{
      state = State0 = #state{
        key2ref = Key2Ref0,
        queries = Queries0
      },
      init = Init0,
      destroy = Destroy0
    }
)->

  Query0 = #query{
    key = Key,
    count = Count0
  } = maps:get(Ref, Queries0),

  Count = Count0 - RefCount,
  if
    Count > 0->
      Query = Query0#query{
        count = Count
      },
      Queries = Queries0#{
        Ref => Query
      },

      Batch#batch{
        state = State0#state{
          queries = Queries
        }
      };
    true ->
      % The query is left without subscriptions
      Queries = maps:remove(Ref, Queries0),
      Key2Ref = maps:remove(Key, Key2Ref0),

      {Init, Destroy} =
        case maps:is_key(Ref, Init0) of
          true ->
            % The query is created within the batch, it is not indexed yet
            {maps:remove(Ref, Init0), Destroy0};
          _->
            {Init0, Destroy0#{ Ref => Query0 }}
        end,

      Batch#batch{
        state = State0#state{
          key2ref = Key2Ref,
          queries = Queries
        },
        init = Init,
        destroy = Destroy
      }
  end.

add_client(
    Ref,
    Subscription = #subscribe{
      client = ClientID
    },
    State = #state{
      clients = Clients
    }
)->

  case maps:is_key(ClientID, Clients) of
    true ->
      add_client_sub(Ref, Subscription, State);
    _->
      init_client(Ref, Subscription, State)
  end.

add_client_sub(
    Ref,
    #subscribe{
      client = ClientID,
      id = SubsID
    },
    State0 = #state{
      clients = Clients0
    }
)->

  % Add new subscription to the existing client
  Client0 = #client{
    subs = Subs0
  } = maps:get(ClientID, Clients0),

  Subs = Subs0#{
    SubsID => Ref
  },
  Client = Client0#client{
    subs = Subs
  },

  Clients = Clients0#{
    ClientID => Client
  },

  State0#state{
    clients = Clients
  }.

init_client(
    Ref,
    #subscribe{
      client = ClientID,
      id = SubsID
    },
    State0 = #state{
      clients = Clients0
    }
)->
  % Add new client
  Subs = #{
    SubsID => Ref
  },

  MonitorRef = erlang:monitor(process, ClientID),

  Client = #client{
    monitor_ref = MonitorRef,
    subs = Subs
  },

  Clients = Clients0#{
    ClientID => Client
  },

  State0#state{
    clients = Clients
  }.

remove_client(
    ClientID,
    SubsID,
    State0 = #state{
      clients = Clients0
    }
)->
  maybe
    #{
      ClientID := Client0 =#client{
        monitor_ref = MonitorRef,
        subs = Subs0
      }
    } ?= Clients0,
    true ?= maps:is_key(SubsID, Subs0),

    Subs = maps:remove(SubsID, Subs0),
    Clients =
      if
        map_size(Subs) > 0->
          Client = Client0#client{
            subs = Subs
          },
          Clients0#{
            ClientID => Client
          };
        true ->
          erlang:demonitor(MonitorRef),
          maps:remove(ClientID, Clients0)
      end,

    State0#state{
      clients = Clients
    }
  else
    _->
      State0
  end.

destroy_client(
    ClientID,
    Batch0 = #batch{
      state = #state{
        clients = Clients0
      }
    }
)->
  case Clients0 of
    #{
      ClientID := #client{
        subs = Subs
      }
    } ->
      % Group the client subscriptions by queries
      RefCounts =
        maps:fold(
          fun(_SubsID, Ref, Acc)->
            Count = maps:get(Ref, Acc, 0),
            Acc#{
              Ref => Count + 1
            }
          end,
          #{},
          Subs
        ),

      Batch = #batch{
        state = State = #state{
          clients = Clients
        },
        operations = Operations
      } =
        maps:fold(
          fun(Ref, RefCount, Acc)->
            remove_query_clients(Ref, RefCount, Acc)
          end,
          Batch0,
          RefCounts
        ),

      Batch#batch{
        state = State#state{
          clients = maps:remove(ClientID, Clients)
        },
        operations = [{destroy_query_client, ClientID, maps:keys(RefCounts)}|Operations]
      };
    _->
      Batch0
  end.

%%------------------------------------------------------------
%%  Search engine
%%------------------------------------------------------------
compile_conditions({<<".pattern">>,'=',PatternID})->
  Patterns = [PatternID|ecomet_pattern:get_children_recursive(PatternID)],
  {'OR',[{<<".pattern">>,':=',P}||P<-Patterns]};
compile_conditions({<<".path">>,'=',Path})->
  {<<".oid">>,'=',?OID(Path)};
compile_conditions({'AND',Conditions})->
  {'AND',[ compile_conditions(C) || C <- Conditions ]};
compile_conditions({'OR',Conditions})->
  {'OR',[ compile_conditions(C) || C <- Conditions ]};
compile_conditions({'ANDNOT',C1,C2})->
  {'ANDNOT',compile_conditions(C1),compile_conditions(C2)};
compile_conditions(Condition)->
  Condition.

compile_index([{[Tag|_]=And,Not}|Rest], DBs)->
  [#index{
    tag = Tag,
    '&' = ?NEW_SET(And),
    '!'= ?NEW_SET(Not),
    db = DBs } | compile_index( Rest, DBs ) ];
compile_index([], _DBs)->
  [].

update_index(Adds, Removes)->
  % Group the index entries by tags to update each tag once
  AddsByTag = group_index(Adds, #{}),
  RemovesByTag = group_index(Removes, #{}),
  Tags = maps:keys(maps:merge(AddsByTag, RemovesByTag)),
  lists:foreach(
    fun(Tag)->
      update_tag_index(Tag, maps:get(Tag, AddsByTag, []), maps:get(Tag, RemovesByTag, []))
    end,
    Tags
  ).

group_index([{ID, QueryIndex}|Rest], Acc0)->
  Acc =
    lists:foldl(
      fun(#index{tag = Tag}=Index, TagAcc)->
        Entries = maps:get(Tag, TagAcc, []),
        TagAcc#{
          Tag => [{Index, ID}|Entries]
        }
      end,
      Acc0,
      QueryIndex
    ),
  group_index(Rest, Acc);
group_index([], Acc)->
  Acc.

update_tag_index(Tag, Adds, Removes)->

  Indexes0 =
    case ets:lookup(?S_INDEX,{tag,Tag}) of
      [{_,TagIndexes}]-> TagIndexes;
      []-> #{}
    end,

  Indexes1 =
    lists:foldl(
      fun({Index, ID}, Acc)->
        case Acc of
          #{Index := Subscribers}->
            RestSubscribers = maps:remove( ID, Subscribers ),
            if
              map_size(RestSubscribers) =:= 0 ->
                maps:remove(Index, Acc);
              true ->
                Acc#{ Index => RestSubscribers }
            end;
          _->
            Acc
        end
      end,
      Indexes0,
      Removes
    ),

  Indexes =
    lists:foldl(
      fun({Index, ID}, Acc)->
        Subscribers = maps:get(Index, Acc, #{}),
        Acc#{ Index => Subscribers#{ID => true}}
      end,
      Indexes1,
      Adds
    ),

  case {map_size( Indexes0 ), map_size( Indexes )} of
    {0, 0}->
      global_reset( Tag );
    {_, 0}->
      ets:delete(?S_INDEX,{tag,Tag}),
      global_reset( Tag );
    {0, _}->
      ets:insert(?S_INDEX, { {tag,Tag}, Indexes }),
      global_set( Tag );
    _->
      ets:insert(?S_INDEX, { {tag,Tag}, Indexes })
  end.

global_set(Tag)->
  ets:insert(?S_GLOBAL, {{'@tag', Tag}, true}).

global_reset(Tag)->
  ets:insert(?S_GLOBAL, {{'@tag', Tag}, false}).

global_update()->
  case global_tags(ets:first_lookup(?S_GLOBAL),{[],[]}) of
    {[],[]}->
      ok;
    {Add, Del}->
      AddSet = ?NEW_SET(Add),
      DelSet = ?NEW_SET(Del),
      {Version0, Global0} = global_snapshot_data(),
      Global = ?SET_ANDNOT(
        ?SET_OR(Global0,AddSet),
        DelSet
      ),
      Version = Version0 + 1,
      ets:insert(?S_GLOBAL, [
        {?GLOBAL_SNAPSHOT_VERSION, Version},
        {?GLOBAL_SNAPSHOT_DATA, {Version,Global}}
      ]),
      ecomet_subscription_object:global_update({AddSet,DelSet}, Version)
  end.

global_tags({{'@tag',Tag}=Key,[{_,true}]}, {Add,Del})->
  ets:delete(?S_GLOBAL,Key),
  global_tags(ets:next_lookup(?S_GLOBAL, Key),{[Tag|Add],Del});
global_tags({{'@tag',Tag}=Key,[{_,false}]}, {Add,Del})->
  ets:delete(?S_GLOBAL,Key),
  global_tags(ets:next_lookup(?S_GLOBAL, Key),{Add,[Tag|Del]});
global_tags(_, Acc)->
  Acc.

global_reset_update()->
  ets:select_delete(?S_GLOBAL,[{
    {{'@tag','_'},'_'},
    [],
    [true]
  }]).

%---------------------------------------------------------
% Utilities
%---------------------------------------------------------
sub2ref(ClientID, SubsID, Clients)->
  case Clients of
    #{
      ClientID := #client{
        subs = #{
          SubsID := Ref
        }
      }
    }->
      Ref;
    _->
      undefined
  end.
