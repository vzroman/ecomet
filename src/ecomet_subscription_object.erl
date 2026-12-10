

-module(ecomet_subscription_object).

-include("ecomet.hrl").
-include("ecomet_subscription.hrl").

-define(CALL_TIMEOUT, infinity).
-define(NAME(N),list_to_atom("ecomet_subscription_object_"++integer_to_list(N))).
-define(WORKER(OID, Size), ?NAME(erlang:phash2(OID, Size))).
-define(WORKER(OID), ?WORKER(OID, ecomet_subscription_pool:get_size())).

%%=================================================================
%%        API
%%=================================================================
-export([
  subscribe/1,
  unsubscribe/2,
  verify/0
]).

%%=================================================================
%%        Transaction API
%%=================================================================
-export([
  on_commit/1
]).

%%=================================================================
%%        Query API
%%=================================================================
-export([
  group_by_workers/1,
  init_query/3,
  add_query_client/2,
  remove_query_client/3,
  cancel_query/1
]).

%%=================================================================
%%        OTP API
%%=================================================================
-export([
  start_link/1,
  init/1,
  handle_call/3,
  handle_cast/2,
  handle_info/2,
  terminate/2,
  code_change/3
]).

-record(state, {
  objects,
  clients,
  queries
}).

-record(object,{
  instance,
  clients
}).

-record(query,{
  dbs,
  conditions,
  clients,
  set
}).

-record(wait_query,{
  set
}).

-record(client,{
  monitor,
  rights,
  subs
}).

-record(o_client,{
  access,
  subs
}).

-record(o_sub,{
  fields,
  read,
  no_feedback,
  oid
}).

-record(q_sub,{
  fields,
  read,
  no_feedback,
  query
}).

-record(notification,{
  oid,
  instance,
  client_id,
  subs_id,
  actor,
  action,
  no_feedback,
  updates,
  subs_fields,
  read,
  fields
}).

%%=================================================================
%%        API
%%=================================================================
subscribe(
    Subscription=#subscribe{
      conditions = OID
    }
)->
  case ecomet_subscription_pool:get_size() of
    0 ->
      throw(subscriptions_off);
    _->
      case gen_server:call(?WORKER(OID), Subscription, ?CALL_TIMEOUT) of
        ok -> ok;
        {error, Error} -> throw(Error)
      end
  end.

unsubscribe(Client, SubsID)->
  [gen_server:cast(?NAME(N), {unsubscribe, Client, SubsID}) || N <-ecomet_subscription_pool:get_workers()],
  ok.

verify()->
  case ecomet_subscription_pool:get_size() of
    0 ->
      ignore;
    _->
      [gen_server:cast(?NAME(N), verify) || N <- ecomet_subscription_pool:get_workers()],
      ok
  end.

%%=================================================================
%%        Transaction API
%%=================================================================
on_commit([_|_] = Log)->
  Nodes = with_local_node(ecomet_subscription_nodes:get_active()),
  broadcast(Log, Nodes),
  ok;
on_commit( _Log )->
  ignore.

with_local_node(Nodes)->
  case ecomet_subscription_pool:get_size() of
    Size when is_integer(Size), Size > 0 ->
      [{node(), Size} | Nodes];
    _->
      Nodes
  end.

broadcast([Log = #{oid := OID} | Rest], Nodes)->
  Message = {notify, Log},
  broadcast_nodes(Nodes, OID, Message),
  broadcast(Rest, Nodes);
broadcast([], _Nodes)->
  ok.

broadcast_nodes([{Node, Size}|Rest], OID, Message)->
  Worker = ?WORKER(OID, Size),
  if
    node()=:=Node ->
      Worker ! Message;
    true ->
      ecall:send({Worker, Node}, Message)
  end,
  broadcast_nodes(Rest, OID, Message);
broadcast_nodes([], _OID, _Message)->
  ok.

%%=================================================================
%%        Query API
%%=================================================================
group_by_workers(Set)->
  ecomet_resultset:foldl(
    fun(OID, Acc)->
      Worker = ?WORKER(OID),
      WorkerAcc0= maps:get(Worker, Acc),
      Acc#{
        Worker => ecomet_resultset:add_oid(OID, WorkerAcc0)
      }
    end,
    maps:from_list([{?NAME(N), ecomet_resultset:new()}|| N <- ecomet_subscription_pool:get_workers()]),
    Set
  ).

% The initial set has to be grouped by workers
init_query(Ref, Subscription, ByWorkers)->
  maps:foreach(
    fun(Worker, Set)->
      gen_server:cast(Worker, {init_query, Ref, Subscription, Set})
    end,
    ByWorkers),
  ok.

add_query_client(Ref, Subscription)->
  [gen_server:cast(?NAME(N), {add_query_client, Ref, Subscription}) || N <-ecomet_subscription_pool:get_workers()],
  ok.

remove_query_client(Ref, ClientID, SubsID)->
  [gen_server:cast(?NAME(N), {remove_query_client, Ref, ClientID, SubsID}) || N <-ecomet_subscription_pool:get_workers()],
  ok.

cancel_query(Ref)->
  [gen_server:cast(?NAME(N), {cancel_query, Ref}) || N <-ecomet_subscription_pool:get_workers()],
  ok.

%%=================================================================
%%        OTP
%%=================================================================
start_link(N)->
  gen_server:start_link({local,?NAME(N)}, ?MODULE, [], [{spawn_opt,[{message_queue_data, off_heap}]}]).


init([]) ->
  {ok, #state{
    objects = #{},
    clients = #{},
    queries = #{}
  }}.

%%===================================================================
%% OTP generic server callbacks
%%===================================================================
handle_call(#subscribe{} = Subscription, _From, State0) ->
  ?LOGDEBUG("subscribe ~p",[Subscription]),
  try
    State = add_subscription(Subscription, State0),
    {reply, ok, State}
  catch
    _:E:S->
      ?LOGERROR("add object subscription error: ~p, stack ~p",[E,S]),
      {reply, {error, E}, State0}
  end;
handle_call(Request, From, State) ->
  ?LOGWARNING("unexpected call request ~p from ~p", [Request, From]),
  {reply, {error, {unexpected_call, Request}}, State}.

handle_cast({unsubscribe, Client, SubsID}, State0) ->
  ?LOGDEBUG("unsubscribe ~p ~p",[Client, SubsID]),
  try
    State = unsubscribe(Client, SubsID, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("remove object subscription error: ~p, stack ~p",[E,S]),
      {noreply, State0}
  end;

handle_cast({init_query, Ref, Subscription, Set}, State0) ->
  ?LOGDEBUG("init_query: Ref ~p, Subscription ~p",[Ref, Subscription]),
  try
    State = add_query(Ref, Subscription, Set, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("add new query error: ~p, stack ~p",[E,S]),
      {noreply, State0}
  end;

handle_cast({add_query_client, Ref, Subscription}, State0) ->
  ?LOGDEBUG("add_query_client: Ref ~p, Subscription ~p",[Ref, Subscription]),
  try
    State = add_query_client(Ref, Subscription, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("~p add query client error: ~p, stack ~p",[Ref,E,S]),
      {noreply, State0}
  end;

handle_cast({remove_query_client, Ref, ClientID, SubsID}, State0) ->
  ?LOGDEBUG("remove_query_client: Ref ~p, ClientID ~p, SubsID ~p",[Ref, ClientID, SubsID]),
  try
    State = remove_query_client(Ref, ClientID, SubsID, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("remove query client error: ~p, stack ~p",[E,S]),
      {noreply, State0}
  end;

handle_cast({cancel_query, Ref}, State0) ->
  ?LOGDEBUG("cancel_query: Ref ~p",[Ref]),
  try
    State = cancel_query(Ref, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("cancel query error: ~p, stack ~p",[E,S]),
      {noreply, State0}
  end;

handle_cast(verify, State0) ->
  ?LOGDEBUG("verify subscription object state"),
  try
    State = verify_state(State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("subscription object verification error: ~p, stack ~p",[E,S]),
      {noreply, State0}
  end;

handle_cast(Request,State) ->
  ?LOGWARNING("unexpected cast request ~p", [Request]),
  {noreply, State}.

handle_info({notify, Log}, State0) ->
  try
    State = notify(Log, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("notify error: log ~p, error ~p, stack ~p",[Log,E,S]),
      {noreply, State0}
  end;

handle_info({'DOWN', _Ref, process, Client, Reason}, State0) ->
  ?LOGDEBUG("destroy_client ~p, reason ~p",[Client, Reason]),
  try
    State = destroy_client(Client, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("remove object subscription error: ~p, stack ~p",[E,S]),
      {noreply, State0}
  end;

handle_info(Info, State) ->
  ?LOGWARNING("unexpected info event ~p", [Info]),
  {noreply, State}.

terminate(_Reason, _State) ->
  ok.

code_change(_OldVsn, State, _Extra) ->
  {ok, State}.


%-------------------------------------------------------------------
%  Object subscriptions
%-------------------------------------------------------------------
add_subscription(
    Subscription = #subscribe{
      conditions = OID,
      client = ClientID,
      id = SubsID,
      deps = Fields,
      read = Read,
      params = #{
        no_feedback := NoFeedback
      }
    },
    State0 = #state{
      clients = Clients
    }
)->

  case Clients of
    #{
      ClientID := #client{
        subs = #{
          SubsID := _
        }
      }
    } ->
      % The subscription already exists, ignore
      throw({not_unique_subscription, SubsID});
    _->
      State1 = add_object(Subscription, State0),

      Sub = #o_sub{
        fields = Fields,
        read = Read,
        no_feedback = NoFeedback,
        oid = OID
      },
      State = add_client(Subscription, Sub, State1),
      init_subscription(Subscription, OID, maps:get(OID, State#state.objects)),
      State
  end.

unsubscribe(
    ClientID,
    SubsID,
    State0 = #state{
      clients = Clients
    }
)->

  case Clients of
    #{
      ClientID := #client{
        subs = #{
          SubsID := #o_sub{}
        }
      }
    }->
      State1 = remove_object_subscription(ClientID, SubsID, State0),
      remove_client_subs(ClientID, [SubsID], State1);
    _->
      % The query subscriptions are removed only by the query server
      State0
  end.

destroy_client(
    ClientID,
    State0 = #state{
      clients = Clients
    }
)->
  case Clients of
    #{
      ClientID := #client{
        subs = ClientSubs
      }
    } ->
      lists:foldl(
        fun(SubsID, Acc)->
          unsubscribe(ClientID, SubsID, Acc)
        end,
        State0,
        maps:keys(ClientSubs)
      );
    _->
      State0
  end.

%-------------------------------------------------------------------
%  Query subscriptions
%-------------------------------------------------------------------
add_query(
    Ref,
    Subscription = #subscribe{
      dbs = DBs,
      conditions = Conditions
    },
    Set0,
    State0 = #state{
      queries = Queries0
    }
)->
  Set = init_query_set(maps:get(Ref, Queries0, undefined), Subscription, Set0),

  Query0 = #query{
    dbs = DBs,
    conditions = Conditions,
    clients = #{},
    set = Set
  },

  {Objects, Query1} = add_query_to_objects(Subscription, Query0, State0),
  Query = add_client_to_query(Subscription, Query1),

  Queries = Queries0#{
    Ref => Query
  },

  State1 = State0#state{
    queries = Queries,
    objects = Objects
  },

  add_query_sub(Ref, Subscription, State1).

init_query_set(
    #wait_query{
      set = WaitSet
    },
    #subscribe{
      conditions = Conditions
    },
    Set0
)->
  ecomet_resultset:foldl(
    fun(OID, RS)->
      try
        Object = ecomet_object:construct(OID),
        Fields = ecomet_object:read_all(Object),
        case ecomet_resultset:direct(Conditions, Fields) of
          true ->
            ecomet_resultset:add_oid(OID, RS);
          _->
            ecomet_resultset:remove_oid(OID, RS)
        end
      catch
        _:_->
          ecomet_resultset:remove_oid(OID, RS)
      end
    end,
    Set0,
    WaitSet
  );
init_query_set(_NoWaitQuery, _Subscription, Set)->
  Set.

add_query_client(
    Ref,
    Subscription,
    State0 = #state{
      queries = Queries0
    }
)->
  case Queries0 of
    #{ Ref := Query0}->
      Query = add_client_to_query(Subscription, Query0),
      Queries = Queries0#{
        Ref => Query
      },
      State1 = State0#state{
        queries = Queries
      },
      State2 = add_query_sub(Ref, Subscription, State1),

      Objects = add_query_client_to_objects(Subscription, Query, State2),
      State2#state{
        objects = Objects
      };
    _->
      ?LOGWARNING("attempt to add client to unknown query ~p",[Ref]),
      State0
  end.

remove_query_client(
    Ref,
    ClientID,
    SubsID,
    State0 = #state{
      queries = Queries0,
      objects = Objects0
    }
)->
  case Queries0 of
    #{
      Ref := Query0 = #query{
        clients = #{
          ClientID := #{
            SubsID := _
          }
        }
      }
    }->
      Query = remove_client_from_query(ClientID, SubsID, Query0),
      State1 = remove_client_subs(ClientID, [SubsID], State0),

      Objects = remove_query_client_from_objects(ClientID, SubsID, Query, Objects0),

      Queries =
        case has_clients( Query ) of
          true ->
            Queries0#{
              Ref => Query
            };
          _->
            maps:remove(Ref, Queries0)
        end,

      State1#state{
        queries = Queries,
        objects = Objects
      };
    #{Ref := #query{}}->
      % The subscription is not in the query
      State0;
    #{Ref := #wait_query{}}->
      State0;
    _->
      ?LOGWARNING("attempt to remove client from unknown query ~p",[Ref]),
      State0
  end.

cancel_query(
    Ref,
    State0 = #state{
      queries = Queries0
    }
)->
  case Queries0 of
    #{Ref := #wait_query{}}->
      % The query is cancelled before it is initialized, the objects wait for nothing
      Queries = maps:remove(Ref, Queries0),
      State0#state{
        queries = Queries
      };
    _->
      State0
  end.

add_client_to_query(
    #subscribe{
      client = ClientID,
      id = SubsID
    },
    Query0 = #query{
      clients = Clients0
    }
)->
  ClientSubs0 = maps:get(ClientID, Clients0, #{}),
  ClientSubs = ClientSubs0#{
    SubsID => true
  },

  Clients = Clients0#{
    ClientID => ClientSubs
  },

  Query0#query{
    clients = Clients
  }.

remove_client_from_query(
    ClientID,
    SubsID,
    Query0 = #query{
      clients = QueryClients0
    }
)->
  QueryClients =
    case maps:get(ClientID, QueryClients0, undefined) of
      undefined ->
        QueryClients0;
      ClientSubs0 when is_map(ClientSubs0) ->
        ClientSubs = maps:remove(SubsID, ClientSubs0),
        case map_size(ClientSubs) of
          0 ->
            maps:remove(ClientID, QueryClients0);
          _->
            QueryClients0#{
              ClientID => ClientSubs
            }
        end
    end,
  Query0#query{
    clients = QueryClients
  };
remove_client_from_query(
    _ClientID,
    _SubsID,
    Query0 = #wait_query{}
)->
  Query0.


add_query_sub(
    Ref,
    Subscription = #subscribe{
      deps = Fields,
      read = Read,
      params = #{
        no_feedback := NoFeedback
      }
    },
    State
)->
  Sub = #q_sub{
    fields = Fields,
    read = Read,
    no_feedback = NoFeedback,
    query = Ref
  },

  add_client(Subscription, Sub, State).

%-------------------------------------------------------------------
%  State transformations
%-------------------------------------------------------------------
add_object(
    Subscription = #subscribe{
      conditions = OID
    },
    State = #state{
      objects = Objects
    }
)->
  case maps:is_key(OID, Objects) of
    true ->
      add_object_sub(Subscription, State);
    _->
      init_object( Subscription, State)
  end.

add_object_sub(
    Subscription = #subscribe{
      conditions = OID,
      client = ClientID,
      id = SubsID
    },
    State0 = #state{
      objects = Objects0
    }
)->

  %---------Update already existing object---------------
  Object0 = maps:get(OID, Objects0),

  UG = client_rights(Subscription, State0),
  Object = add_object_client(ClientID, SubsID, UG, Object0),

  Objects = Objects0#{
    OID => Object
  },

  State0#state{
    objects = Objects
  }.

init_object(
    Subscription = #subscribe{
      conditions = OID,
      client = ClientID,
      id = SubsID
    },
    State0 = #state{
      objects = Objects0
    }
)->
  %---------Init new object---------------
  Object0 = init_new_object(Subscription, OID),

  UG = client_rights(Subscription, State0),
  Object = add_object_client(ClientID, SubsID, UG, Object0),

  Objects = Objects0#{
    OID => Object
  },

  State0#state{
    objects = Objects
  }.

init_new_object(
    #subscribe{
      params = #{
        stateless := true
      }
    },
    OID
)->
  % The object of a stateless subscription is not checked
  init_new_object(OID);
init_new_object(_Subscription, OID)->
  case ecomet_object:exists(OID) of
    false -> throw({not_exists, OID});
    true -> ok
  end,
  init_new_object(OID).

init_new_object(OID)->
  Instance = ecomet_object:construct( OID ),

  #object{
    instance = Instance,
    clients = #{}
  }.

remove_object_subscription(
    ClientID,
    SubsID,
    State0 = #state{
      clients = Clients,
      objects = Objects0
    }
)->

  #client{
    subs = #{
      SubsID:=#o_sub{
        oid = OID
      }
    }
  } = maps:get(ClientID, Clients),
  Object0 = maps:get(OID, Objects0),

  Object = remove_object_client(ClientID, SubsID, Object0),

  Objects =
    case has_clients(Object) of
      true ->
        Objects0#{
          OID => Object
        };
      _->
        maps:remove(OID, Objects0)
    end,

  State0#state{
    objects = Objects
  }.


add_object_client(
    ClientID,
    SubsID,
    UG,
    Object = #object{
      clients = ObjectClients
    }
)->

  case maps:is_key(ClientID, ObjectClients) of
    true ->
      add_object_client_sub(ClientID, SubsID, Object);
    _->
      init_object_client(ClientID, SubsID, UG, Object)
  end.

add_object_client_sub(
    ClientID,
    SubsID,
    Object0 = #object{
      clients = ObjectClients0
    }
)->
  Client0 = #o_client{
    subs = Subs0
  } = maps:get(ClientID, ObjectClients0),

  %-----------Add subscription to the existing client------------
  Subs = Subs0#{
    SubsID => true
  },
  Client = Client0#o_client{
    subs = Subs
  },
  Clients = ObjectClients0#{
    ClientID => Client
  },
  Object0#object{
    clients = Clients
  }.

init_object_client(
    ClientID,
    SubsID,
    UG,
    Object0 = #object{
      clients = Clients0
    }
)->
  %-----------Add new client-------------------
  Access = object_access(UG, Object0),
  Client = #o_client{
    access = Access,
    subs = #{
      SubsID => true
    }
  },

  Clients = Clients0#{
    ClientID => Client
  },
  Object0#object{
    clients = Clients
  }.

remove_object_client(
    ClientID,
    SubsID,
    Object0 = #object{
      clients = Clients0
    }
)->

  Client0 = #o_client{
    subs = Subs0
  } = maps:get(ClientID, Clients0),

  Subs = maps:remove(SubsID, Subs0),
  Clients =
    case map_size(Subs) of
      0 ->
        maps:remove(ClientID, Clients0);
      _->
        Client = Client0#o_client{
          subs = Subs
        },
        Clients0#{
          ClientID => Client
        }
    end,

  Object0#object{
    clients = Clients
  }.

add_client(
    Subscription = #subscribe{
      client = ClientID
    },
    Sub,
    State = #state{
      clients = Clients
    }
)->

  case maps:is_key(ClientID, Clients) of
    true ->
      add_client_sub(Subscription, Sub, State);
    _->
      init_client(Subscription, Sub, State)
  end.

add_client_sub(
    #subscribe{
      client = ClientID,
      id = SubsID
    },
    Sub,
    State0 = #state{
      clients = Clients0
    }
)->

  %----------add subscription to the existing client--------------
  Client0 = #client{
    subs = Subs0
  } = maps:get(ClientID, Clients0),

  Subs = Subs0#{
    SubsID => Sub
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
   #subscribe{
     client = ClientID,
     id = SubsID,
     rights = UG
    },
    Sub,
    State0 = #state{
      clients = Clients0
    }
)->
  %-------------Add new client------------------
  Subs = #{
    SubsID => Sub
  },

  Ref = erlang:monitor(process, ClientID),
  Client = #client{
    monitor = Ref,
    rights = UG,
    subs = Subs
  },

  Clients = Clients0#{
    ClientID => Client
  },
  State0#state{
    clients = Clients
  }.

remove_client_subs(
    ClientID,
    SubsIDs,
    State0 = #state{
      clients = Clients0
    }
)->

  case Clients0 of
    #{
      ClientID := Client0 = #client{
        monitor = MonitorRef,
        subs = Subs0
      }
    }->
      Subs = maps:without(SubsIDs, Subs0),
      Clients =
        if
          map_size(Subs) > 0->
            Client = Client0#client{
              subs = Subs
            },
            Clients0#{
              ClientID => Client
            };
          true->
            erlang:demonitor(MonitorRef),
            maps:remove(ClientID, Clients0)
        end,

      State0#state{
        clients = Clients
      };
    _->
      State0
  end.

init_subscription(
    #subscribe{
      params = #{
        stateless := true
      }
    },
    _OID,
    _Object
)->
  % The subscription is stateless
  ignore;

init_subscription(
    #subscribe{
      client = ClientID,
      id = SubsID,
      deps = SubsFields,
      read = Read
    },
    OID,
    #object{
      instance = Instance,
      clients = ObjectClients
    }
)->
  #o_client{
    access = HasAccess
  } = maps:get(ClientID, ObjectClients),

  if
    HasAccess ->
      % Send create to the client
      send_notification(#notification{
        oid = OID,
        instance = Instance,
        client_id = ClientID,
        subs_id = SubsID,
        action = init,
        subs_fields = SubsFields,
        read = Read
      });
    true->
      ignore
  end.

add_query_to_objects(
    Subscription = #subscribe{
      client = ClientID,
      id = SubsID
    },
    #query{
      set = Set
    } = Query0,
    State = #state{
      objects = Objects0
    }
)->
  UG = client_rights(Subscription, State),
  NewClients = new_object_clients(ClientID, SubsID),

  ecomet_resultset:foldl(
    fun(OID, {AccObjects0, AccQuery0})->
      try
        Object0 =
          case AccObjects0 of
            #{ OID := ExistingObject }->
              ExistingObject;
            _->
              init_new_object(Subscription, OID)
          end,
        add_query_client_to_object(ClientID, SubsID, UG, NewClients, Object0)
      of
        Object->
          % The object is initialized, the failed create is not a reason to ignore it
          init_subscription(Subscription, OID, Object),
          AccObjects = AccObjects0#{
            OID => Object
          },
          {AccObjects, AccQuery0}
      catch
        _:R->
          ?LOGINFO("~p ignore to add object to query, reason ~p",[OID, R]),
          AccQuery = AccQuery0#query{
            set = ecomet_resultset:remove_oid(OID, AccQuery0#query.set)
          },
          {AccObjects0, AccQuery}
      end
    end,
    {Objects0, Query0},
    Set
  ).

add_query_client_to_objects(
    Subscription = #subscribe{
      client = ClientID,
      id = SubsID
    },
    #query{
      set = Set
    },
    State = #state{
      objects = Objects0
    }
)->
  UG = client_rights(Subscription, State),
  NewClients = new_object_clients(ClientID, SubsID),

  ecomet_resultset:foldl(
    fun(OID, Acc)->
      Object0 = maps:get(OID, Acc),
      Object = add_query_client_to_object(ClientID, SubsID, UG, NewClients, Object0),
      init_subscription(Subscription, OID, Object),
      Acc#{
        OID => Object
      }
    end,
    Objects0,
    Set
  ).

remove_query_client_from_objects(
    ClientID,
    SubsID,
    #query{
      set = Set
    },
    Objects0
)->
  ecomet_resultset:foldl(
    fun(OID, Acc)->
      case Acc of
        #{ OID := Object0 }->
          Object = remove_object_client(ClientID, SubsID, Object0),
          case has_clients(Object) of
            true ->
              Acc#{
                OID => Object
              };
            _->
              maps:remove(OID, Acc)
          end;
        _->
          ?LOGWARNING("attempt to remove query client ~p from unknown object ~p",[ClientID, OID]),
          Acc
      end
    end,
    Objects0,
    Set
  ).


add_query_client_to_object(
    ClientID,
    SubsID,
    UG,
    NewClients,
    Object0 = #object{
      clients = Clients0
    }
)->

  case maps:is_key(ClientID, Clients0) of
    true ->
      add_object_client_sub(ClientID, SubsID, Object0);
    _->
      %-----------Add new client-------------------
      % If the object can't be read it is already deleted, the client has no access
      Access = try object_access(UG, Object0) catch _:_-> false end,
      #{
        Access := NewObjectClients = #{
          ClientID := Client
        }
      } = NewClients,

      Clients =
        case map_size(Clients0) of
          0 ->
            NewObjectClients;
          _->
            Clients0#{
              ClientID => Client
            }
        end,
      Object0#object{
        clients = Clients
      }
  end.

% The client that is new to the objects takes the same term in all of them,
% the result is keyed by the access
new_object_clients(ClientID, SubsID)->
  Subs = #{
    SubsID => true
  },
  #{
    true => #{
      ClientID => #o_client{
        access = true,
        subs = Subs
      }
    },
    false => #{
      ClientID => #o_client{
        access = false,
        subs = Subs
      }
    }
  }.

% The rights are fixed for the client since its first subscription
client_rights(
    #subscribe{
      client = ClientID,
      rights = UG
    },
    #state{
      clients = Clients
    }
)->
  case Clients of
    #{
      ClientID := #client{
        rights = ClientUG
      }
    }->
      ClientUG;
    _->
      UG
  end.

object_access(is_admin, _Object)->
  true;
object_access(
    UG,
    #object{
      instance = Object
    }
)->
  {ok,RG} = ecomet:read_field(Object,<<".readgroups">>),
  check_access(UG, RG).

check_access(is_admin, _RG)->
  true;
check_access(UG, RG) when is_list(RG)->
  case ordsets:intersection(UG, ordsets:from_list(RG)) of
    [] -> false;
    _->true
  end;
check_access(_UG, _RG)->
  false.

has_clients(#object{
  clients = Clients
})->
  map_size(Clients) > 0;

has_clients(#query{
  clients = Clients
})->
  map_size(Clients) > 0.


%-------------------------------------------------------------------
%  Notify
%-------------------------------------------------------------------
% Light update
notify(
    Log = #{
      action := light_update,
      oid := OID,
      fields := Fields
    },
    State0 = #state{
      objects = Objects
    }
)->
  State =
    case maps:is_key(OID, Objects) of
      true ->
        notify_update(Log, Fields, State0);
      _->
        State0
    end,
  State;

notify(
    Log = #{
      action := create,
      oid := OID,
      fields := Fields
    },
    State0 = #state{
      queries = Queries0
    }
)->
  QueriesToCheck = ecomet_subscription_query:find(Log),
  #{
    wait := Wait,
    add := Add
  } = check_queries(OID, Fields, Queries0, QueriesToCheck),

  Queries =
    lists:foldl(
      fun(Qs, Acc)-> maps:merge(Acc,Qs) end,
      Queries0,
      [Wait, Add]
    ),

  Objects = add_queries_to_object(Add, OID, Fields, State0),

  State = State0#state{
    queries = Queries,
    objects = Objects
  },

  LogCreate = Log#{ action => create },
  queries_notify(Add, LogCreate, State),

  State;

notify(
    Log = #{
      oid := OID,
      action := update,
      fields := Fields1,
      fields0 := Fields0
    },
    State0 = #state{
      queries = Queries0,
      objects = Objects0
    }
)->
  Fields = maps:merge(Fields0, Fields1),
  QueriesToCheck = ecomet_subscription_query:find(Log),
  #{
    wait := Wait,
    add := Add,
    del := Del
  } = check_queries(OID, Fields, Queries0, QueriesToCheck),

  LogDelete = Log#{ action => delete },
  queries_notify(Del, LogDelete, State0),

  Queries1 = maps:merge(Queries0, Del),
  Objects1 = remove_queries_from_object(Del, OID, Objects0),

  State1 = State0#state{
    queries = Queries1,
    objects = Objects1
  },

  State2 =
    case maps:is_key(OID, Objects1) of
      true ->
        notify_update(Log, Fields, State1);
      _->
        State1
    end,

  #state{
    queries = Queries2
  } = State2,

  Queries =
    lists:foldl(
      fun(Qs, Acc)-> maps:merge(Acc,Qs) end,
      Queries2,
      [Wait, Add]
    ),

  Objects = add_queries_to_object(Add, OID, Fields, State2),

  State = State2#state{
    queries = Queries,
    objects = Objects
  },

  % The create takes the full fields of the object
  LogCreate = Log#{ action => create, fields => Fields },
  queries_notify(Add, LogCreate, State),

  State;

notify(
    Log = #{
      action := delete,
      oid := OID
    },
    State0 = #state{
      objects = Objects
    }
)->
  case Objects of
    #{
      OID := Object
    }->
      clients_notify(Log, _Fields = #{}, Object, State0),

      State1 = delete_object_from_queries(Object, State0),
      State = delete_object_from_clients(Object, State1),

      State#state{
        objects = maps:remove(OID, Objects)
      };
    _->
      State0
  end.

%-------------------------------------------------
% UPDATE OBJECT RIGHTS
%-------------------------------------------------
notify_update(
    #{
      oid := OID,
      self := Actor,
      action := Action,
      fields := ObjectUpdates = #{
        <<".readgroups">> := RG
      }
    },
    Fields,
    State0 = #state{
      objects = Objects0,
      clients = Clients
    }
)->
  Object0 = #object{
    instance = Instance,
    clients = ObjectClients0
  }= maps:get(OID, Objects0),

  Updates = ordsets:from_list(maps:keys(ObjectUpdates)),

  Notification0 = #notification{
    oid = OID,
    instance = Instance,
    actor = Actor,
    action = Action,
    updates = Updates,
    fields = Fields
  },

  %---------Notify Object Clients----------------------
  ObjectClients =
    maps:fold(
      fun(
          ClientID,
          ObjectClient0 = #o_client{
            access = HasAccess0,
            subs = ClientObjectSubs
          },
          Acc
      )->
        #client{
          rights = UG
        } = maps:get(ClientID, Clients),
        HasAccess = check_access(UG, RG),
        Notification1 =
          if
            HasAccess =:= true, HasAccess0 =:= false ->
              Notification0#notification{
                action = create
              };
            HasAccess =:= false, HasAccess0 =:= true ->
              Notification0#notification{
                action = delete
              };
            HasAccess =:= true->
              Notification0;
            true ->
              ignore
          end,

        if
          Notification1 =/= ignore ->
            subs_notify(Notification1, ClientID, ClientObjectSubs, Clients);
          true ->
            ignore
        end,

        if
          HasAccess =:= HasAccess0 ->
            % The client keeps its term, it can be shared with other objects
            Acc;
          true ->
            ObjectClient = ObjectClient0#o_client{
              access = HasAccess
            },
            Acc#{
              ClientID => ObjectClient
            }
        end
      end,
      ObjectClients0,
      ObjectClients0
    ),

  Object = Object0#object{
    clients = ObjectClients
  },

  Objects = Objects0#{
    OID => Object
  },

  State0#state{
    objects = Objects
  };

%-------------------------------------------------
% simple update
%-------------------------------------------------
notify_update(
    Log = #{
      oid := OID
    },
    Fields,
    State = #state{
      objects = Objects
    }
)->

  Object = maps:get(OID, Objects),

  clients_notify(Log, Fields, Object, State),

  State.

clients_notify(
    Log = #{
      oid := OID,
      self := Actor,
      action := Action
    },
    Fields,
    #object{
      instance = Instance,
      clients = ObjectClients
    },
    #state{
      clients = Clients
    }
)->
  Updates =
    case Log of
      #{ fields := ObjectUpdates }->
        ordsets:from_list(maps:keys(ObjectUpdates));
      _->
        []
    end,

  Notification = #notification{
    oid = OID,
    instance = Instance,
    actor = Actor,
    action = Action,
    updates = Updates,
    fields = Fields
  },

  maps:foreach(
    fun(ClientID, #o_client{
      access = HasAccess,
      subs = ClientObjectSubs
    })->
      if
        HasAccess =:= true ->
          subs_notify(Notification, ClientID, ClientObjectSubs, Clients);
        true ->
          ignore
      end
    end,
    ObjectClients
  ),
  ok.

% NotifySubs is a map keyed by subscription ids of the client, the values are ignored
subs_notify(
    Notification,
    ClientID,
    NotifySubs,
    Clients
)->
  #client{
    subs = ClientSubs
  } = maps:get(ClientID, Clients),

  [begin
     {SubsFields, Read, NoFeedback} = subscription_params(maps:get(SubsID, ClientSubs)),

     send_notification(Notification#notification{
       client_id = ClientID,
       subs_id = SubsID,
       no_feedback = NoFeedback,
       subs_fields = SubsFields,
       read = Read
     })
   end || SubsID := _ <- NotifySubs],
  ok.

% Object and query subscriptions are notified the same way
subscription_params(
    #o_sub{
      fields = SubsFields,
      read = Read,
      no_feedback = NoFeedback
    }
)->
  {SubsFields, Read, NoFeedback};
subscription_params(
    #q_sub{
      fields = SubsFields,
      read = Read,
      no_feedback = NoFeedback
    }
)->
  {SubsFields, Read, NoFeedback}.

send_notification(#notification{
  oid = OID,
  instance = Instance,
  client_id = ClientID,
  subs_id = SubsID,
  actor = Actor,
  action = Action,
  no_feedback = NoFeedback,
  updates = Updates,
  subs_fields = SubsFields,
  read = Read,
  fields = Fields
})->
  if
    ClientID =:= Actor, NoFeedback =:= true->
      ignore;
    true->
      % The failed notification is skipped, the other subscriptions are not affected
      try
        if
          Action=:=light_update; Action =:= update ->
            SubscriptionUpdates =
              case ordsets:is_element('*', SubsFields) of
                true ->
                  Updates;
                _->
                  ordsets:intersection(Updates, SubsFields)
              end,
            if
              length(SubscriptionUpdates) > 0->
                Update = Read( Updates, Fields#{ <<".object">> => Instance } ),
                catch ClientID ! ?SUBSCRIPTION(SubsID, update, OID, Update);
              true ->
                ignore
            end;
          Action =:= create ->
            Update = Read(SubsFields, Fields#{ <<".object">> => Instance }),
            catch ClientID ! ?SUBSCRIPTION(SubsID, create, OID, Update);
          Action =:= init ->
            % The create at subscribe time, the fields are read from the storage
            InitFields = read_subs_fields(Instance, SubsFields),
            Update = Read(SubsFields, InitFields#{ <<".object">> => Instance }),
            catch ClientID ! ?SUBSCRIPTION(SubsID, create, OID, Update);
          Action =:= refresh ->
            % The update with all the fields of the subscription, it is not sent if it is empty
            Update = Read(SubsFields, Fields#{ <<".object">> => Instance }),
            if
              map_size(Update) > 0->
                catch ClientID ! ?SUBSCRIPTION(SubsID, update, OID, Update);
              true ->
                ignore
            end;
          Action =:= delete ->
            catch ClientID ! ?SUBSCRIPTION(SubsID, delete, OID, #{})
        end
      catch
        _:E:S->
          ?LOGERROR(
            "~p notification ~p error: client ~p, subscription ~p, error ~p, stack ~p",
            [OID,Action,ClientID,SubsID,E,S]
          )
      end
  end,
  ok.

% The fields that the subscription takes for the create at subscribe time
read_subs_fields(_Instance, [])->
  #{};
read_subs_fields(Instance, ['*'])->
  ecomet_object:read_all(Instance);
read_subs_fields(Instance, SubsFields)->
  ecomet_object:read_fields(Instance, SubsFields).


% NotifyQueries is a map keyed by query refs, the values are ignored
queries_notify(
    NotifyQueries,
    Log = #{
      oid := OID,
      self := Actor,
      action := Action
    },
    #state{
      objects = Objects,
      clients = Clients,
      queries = Queries
    }
) when map_size(NotifyQueries) > 0->

  case maps:get(OID, Objects, undefined) of
    #object{
      instance = Instance,
      clients = ObjectClients
    }->
      % The log of the create carries the full fields of the object
      Fields = maps:get(fields, Log, #{}),

      Notification = #notification{
        oid = OID,
        instance = Instance,
        actor = Actor,
        action = Action,
        fields = Fields
      },
      [ begin
          #query{
            clients = QueryClients
          } = maps:get(Ref, Queries),
          maps:foreach(
            fun(
                ClientID,
                ClientSubs
            )->
              case ObjectClients of
                #{ClientID := #o_client{access = true}}->
                  subs_notify(Notification, ClientID, ClientSubs, Clients);
                _->
                  ignore
              end
            end,
            QueryClients
          )
        end || Ref := _ <- NotifyQueries];
    _->
      ignore
  end,
  ok;
queries_notify(_Queries, _Log, _State)->
  ok.


check_queries(OID, Fields, Queries, QueriesToCheck)->
  lists:foldl(
    fun(Ref, Acc = #{wait := WaitAcc, add := AddAcc, del := DelAcc})->
      case Queries of
        #{ Ref := Query0 = #query{ conditions = Conditions, set = Set0} }->
          case {ecomet_resultset:direct(Conditions, Fields), ecomet_resultset:contains(OID, Set0)} of
            {true, false}->
              Set = ecomet_resultset:add_oid(OID, Set0),
              Query = Query0#query{
                set = Set
              },
              Acc#{
                add => AddAcc#{ Ref => Query }
              };
            {false, true}->
              Set = ecomet_resultset:remove_oid(OID, Set0),
              Query = Query0#query{
                set = Set
              },
              Acc#{
                del => DelAcc#{ Ref => Query }
              };
            _->
              Acc
          end;
        #{ Ref := WQ0 = #wait_query{ set = Set0 } }->
          Set = ecomet_resultset:add_oid(OID, Set0),
          WQ = WQ0#wait_query{ set = Set },
          Acc#{
            wait => WaitAcc#{ Ref => WQ }
          };
        _->
          Set = ecomet_resultset:add_oid(OID, ecomet_resultset:new()),
          WQ = #wait_query{
            set = Set
          },
          Acc#{
            wait => WaitAcc#{ Ref => WQ }
          }
      end
    end,
    #{
      wait => #{},
      add => #{},
      del => #{}
    },
    QueriesToCheck
  ).

add_queries_to_object(
    AddQueries,
    OID,
    UpdateFields,
    #state{
      objects = Objects0,
      clients = Clients
    }
) when map_size(AddQueries) > 0->
  Object0 =
    case Objects0 of
      #{OID := ExistingObject} ->
        ExistingObject;
      _->
        init_new_object(OID)
    end,

  % UpdateFields are the full fields of the object, they give the access
  % to the clients that are new to the object
  RG = maps:get(<<".readgroups">>, UpdateFields, none),

  ObjectClients =
    maps:fold(
      fun(_Ref, #query{clients = QueryClients}, Acc)->
        add_query_clients(QueryClients, RG, Clients, Acc)
      end,
      Object0#object.clients,
      AddQueries
    ),

  Object = Object0#object{
    clients = ObjectClients
  },

  Objects0#{
    OID => Object
  };
add_queries_to_object(
    _AddQueries,
    _OID,
    _UpdateFields,
    #state{
      objects = Objects
    }
)->
  Objects.

add_query_clients(
    QueryClients,
    RG,
    Clients,
    ObjectClients0
)->
  maps:fold(
    fun(ClientID, QuerySubs, Acc)->
      ObjectClient =
        case Acc of
          #{
            ClientID := ObjectClient0 = #o_client{
              subs = Subs0
            }
          }->
            % The client keeps its access
            ObjectClient0#o_client{
              subs = maps:merge(Subs0, QuerySubs)
            };
          _->
            #client{
              rights = UG
            } = maps:get(ClientID, Clients),
            #o_client{
              access = check_access(UG, RG),
              subs = QuerySubs
            }
        end,
      Acc#{
        ClientID => ObjectClient
      }
    end,
    ObjectClients0,
    QueryClients
  ).


remove_queries_from_object(
    RemoveQueries,
    OID,
    Objects0
) when map_size(RemoveQueries) > 0->
  case Objects0 of
    #{OID := Object0}->
      ObjectClients =
        maps:fold(
          fun(_Ref, #query{clients = QueryClients}, Acc)->
            remove_query_clients(QueryClients, Acc)
          end,
          Object0#object.clients,
          RemoveQueries
        ),

      Object = Object0#object{
        clients = ObjectClients
      },
      case has_clients(Object) of
        true ->
          Objects0#{
            OID => Object
          };
        _->
          maps:remove(OID, Objects0)
      end;
    _->
      Objects0
  end;
remove_queries_from_object(
    _RemoveQueries,
    _OID,
    Objects
)->
  Objects.

remove_query_clients(
    QueryClients,
    ObjectClients0
)->
  maps:fold(
    fun(ClientID, QuerySubs, Acc)->
      ObjectClient0 = #o_client{
        subs = Subs0
      } = maps:get(ClientID, Acc),

      Subs = maps:without(maps:keys(QuerySubs), Subs0),
      case map_size(Subs) of
        0 ->
          maps:remove(ClientID, Acc);
        _->
          ObjectClient = ObjectClient0#o_client{
            subs = Subs
          },
          Acc#{
            ClientID => ObjectClient
          }
      end
    end,
    ObjectClients0,
    QueryClients
  ).

delete_object_from_queries(
    #object{
      instance = Instance,
      clients = ObjectClients
    },
    State0 = #state{
      clients = Clients,
      queries = Queries0
    }
)->

  OID = ecomet_object:get_oid(Instance),

  % The queries of the object are the queries of its subscriptions
  ObjectQueries =
    maps:fold(
      fun(ClientID, #o_client{subs = Subs}, ClientsAcc)->
        #client{
          subs = ClientSubs
        } = maps:get(ClientID, Clients),
        maps:fold(
          fun(SubsID, _, Acc)->
            case ClientSubs of
              #{SubsID := #q_sub{query = Q}}->
                Acc#{
                  Q => true
                };
              _->
                Acc
            end
          end,
          ClientsAcc,
          Subs
        )
      end,
      #{},
      ObjectClients
    ),

  Queries =
    maps:fold(
      fun(Q, _, Acc)->
        Query0 = #query{
          set = Set0
        } = maps:get(Q, Acc),
        Set = ecomet_resultset:remove_oid(OID, Set0),
        Query = Query0#query{
          set = Set
        },
        Acc#{
          Q => Query
        }
      end,
      Queries0,
      ObjectQueries
    ),

  State0#state{
    queries = Queries
  }.

delete_object_from_clients(
    #object{
      clients = ObjectClients
    },
    State0 = #state{
      clients = Clients
    }
)->
  maps:fold(
    fun(
        ClientID,
        #o_client{
          subs = Subs
        },
        Acc
    )->
      #client{
        subs = ClientSubs
      } = maps:get(ClientID, Clients),
      % The query subscriptions stay until the query server removes them
      ObjectSubs = [SubsID || SubsID := #o_sub{} <- maps:with(maps:keys(Subs), ClientSubs)],
      remove_client_subs(ClientID, ObjectSubs, Acc)
    end,
    State0,
    ObjectClients
  ).

%%===================================================================
%%  Verification
%%===================================================================
verify_state(State)->
  State1 = verify_queries(State),
  verify_objects(State1).

%--------------------------------------------------------------------
% Verify queries
%--------------------------------------------------------------------
verify_queries(State0 = #state{queries = Queries})->
  Worker = worker_name(),
  maps:fold(
    fun
      (Ref, #query{}, State)->
        verify_query(Worker, Ref, State);
      (_Ref, _Query, State)->
        State
    end,
    State0,
    Queries
  ).

worker_name()->
  Self = self(),
  [N] = [N || N <- ecomet_subscription_pool:get_workers(), whereis(?NAME(N)) =:= Self],
  ?NAME(N).

verify_query(
    WorkerName,
    Ref,
    State0 = #state{
      queries = Queries
    }
)->
  try
    #query{
      dbs = DBs,
      conditions = Conditions,
      set = Set
    } = maps:get(Ref, Queries),

    ActualSet0 = ecomet_query:system(DBs, rs, Conditions),
    ActualOIDs = resultset_oids(ActualSet0, WorkerName),
    StateOIDs = resultset_oids(Set),
    AddOIDs = ActualOIDs -- StateOIDs,
    DelOIDs = StateOIDs -- ActualOIDs,
    State1 = verify_query_add(Ref, AddOIDs, State0),
    verify_query_delete(Ref, DelOIDs, State1)
  catch
    _:E:S->
      ?LOGERROR("subscription object verification query ~p error: ~p, stack ~p",[Ref,E,S]),
      State0
  end.

resultset_oids(RS)->
  lists:reverse(ecomet_resultset:foldl(
    fun(OID, Acc)-> [OID|Acc] end,
    [],
    RS
  )).

resultset_oids(RS, WorkerName)->
  lists:reverse(ecomet_resultset:foldl(
    fun(OID, Acc)->
      case ?WORKER(OID) of
        WorkerName ->
          [OID|Acc];
        _->
          Acc
      end
    end,
    [],
    RS
  )).

verify_query_add(Ref, AddOIDs, State0)->
  lists:foldl(
    fun(OID, State)->
      verify_query_add_oid(Ref, OID, State)
    end,
    State0,
    AddOIDs
  ).

verify_query_add_oid(
    Ref,
    OID,
    State0 = #state{
      queries = Queries0
    }
)->
  try
    Query0 = #query{set = Set0} = maps:get(Ref, Queries0),
    Object = ecomet_object:construct(OID),
    ActualFields = ecomet_object:read_all(Object),
    Set = ecomet_resultset:add_oid(OID, Set0),
    Query = Query0#query{set = Set},
    Objects = add_queries_to_object(#{Ref => Query}, OID, ActualFields, State0),
    State = State0#state{
      queries = Queries0#{Ref => Query},
      objects = Objects
    },
    ?LOGDEBUG("subscription object verification add object ~p to query ~p",[OID,Ref]),
    queries_notify(
      #{Ref => true},
      #{
        oid => OID,
        self => undefined,
        action => create,
        fields => ActualFields
      },
      State
    ),
    State
  catch
    _:E:S->
      ?LOGERROR(
        "subscription object verification query ~p add object ~p error: ~p, stack ~p",
        [Ref,OID,E,S]
      ),
      State0
  end.

verify_query_delete(Ref, DelOIDs, State0)->
  lists:foldl(
    fun(OID, State)->
      verify_query_delete_oid(Ref, OID, State)
    end,
    State0,
    DelOIDs
  ).

verify_query_delete_oid(
    Ref,
    OID,
    State0 = #state{
      queries = Queries0,
      objects = Objects0
    }
)->
  try
    Query0 = #query{set = Set0} = maps:get(Ref, Queries0),
    queries_notify(
      #{Ref => true},
      #{oid => OID, self => undefined, action => delete},
      State0
    ),
    Set = ecomet_resultset:remove_oid(OID, Set0),
    Query = Query0#query{set = Set},
    Objects = remove_queries_from_object(#{Ref => Query0}, OID, Objects0),
    ?LOGDEBUG("subscription object verification remove object ~p from query ~p",[OID,Ref]),
    State0#state{
      queries = Queries0#{Ref => Query},
      objects = Objects
    }
  catch
    _:E:S->
      ?LOGERROR(
        "subscription object verification query ~p delete object ~p error: ~p, stack ~p",
        [Ref,OID,E,S]
      ),
      State0
  end.

%--------------------------------------------------------------------
% Verify objects
%--------------------------------------------------------------------
verify_objects(State0 = #state{objects = Objects})->
  maps:fold(
    fun(OID, Object, State)->
      try
        verify_object_state(OID, Object, State)
      catch
        _:E:S->
          ?LOGERROR("subscription object verification object ~p error: ~p, stack ~p",[OID,E,S]),
          State
      end
    end,
    State0,
    Objects
  ).

verify_object_state(
    OID,
    Object,
    State0
)->
  case ecomet_object:exists(OID) of
    true ->
      verify_object_access(OID, Object, State0);
    _->
      ?LOGDEBUG("subscription object verification delete object ~p",[OID]),
      notify(#{oid => OID, self => undefined, action => delete}, State0)
  end.

% The missed updates are not known: the access of the clients is recomputed,
% the clients that keep it take all the fields of their subscriptions
verify_object_access(
    OID,
    Object0 = #object{
      instance = Instance,
      clients = ObjectClients0
    },
    State0 = #state{
      objects = Objects0,
      clients = Clients
    }
)->
  % Admins have access to any object
  Users =
    maps:filter(
      fun(ClientID, _ObjectClient)->
        #client{
          rights = UG
        } = maps:get(ClientID, Clients),
        UG =/= is_admin
      end,
      ObjectClients0
    ),

  % One read for .readgroups and for the fields of the subscriptions
  SubsFields = object_subs_fields(OID, ObjectClients0, Clients),
  ReadFields =
    if
      map_size(Users) > 0 ->
        ordsets:add_element(<<".readgroups">>, SubsFields);
      true ->
        SubsFields
    end,

  if
    length(ReadFields) > 0 ->
      ActualFields = ecomet_object:read_fields(Instance, ReadFields),
      RG = maps:get(<<".readgroups">>, ActualFields, none),

      Notification = #notification{
        oid = OID,
        instance = Instance,
        fields = ActualFields
      },

      ObjectClients =
        maps:fold(
          fun(
              ClientID,
              ObjectClient0 = #o_client{
                access = HasAccess0,
                subs = ClientObjectSubs
              },
              Acc
          )->
            #client{
              rights = UG
            } = maps:get(ClientID, Clients),
            case check_access(UG, RG) of
              true when HasAccess0 =:= true ->
                % The client keeps the access, its subscriptions take all their fields
                subs_notify(
                  Notification#notification{action = refresh},
                  ClientID,
                  ClientObjectSubs,
                  Clients
                ),
                Acc;
              HasAccess0 ->
                Acc;
              HasAccess ->
                ?LOGDEBUG(
                  "subscription object verification update object ~p access ~p for client ~p",
                  [OID, HasAccess, ClientID]
                ),
                Action =
                  if
                    HasAccess -> create;
                    true -> delete
                  end,
                subs_notify(
                  Notification#notification{action = Action},
                  ClientID,
                  ClientObjectSubs,
                  Clients
                ),
                ObjectClient = ObjectClient0#o_client{
                  access = HasAccess
                },
                Acc#{
                  ClientID => ObjectClient
                }
            end
          end,
          ObjectClients0,
          ObjectClients0
        ),

      Object = Object0#object{
        clients = ObjectClients
      },

      Objects = Objects0#{
        OID => Object
      },

      State0#state{
        objects = Objects
      };
    true ->
      State0
  end.

% The fields of all the subscriptions of the object
object_subs_fields(
    OID,
    ObjectClients,
    Clients
)->
  SubsFields =
    maps:fold(
      fun(ClientID, #o_client{subs = Subs}, ClientsAcc)->
        #client{
          subs = ClientSubs
        } = maps:get(ClientID, Clients),
        maps:fold(
          fun(SubsID, _, Acc)->
            {Fields, _Read, _NoFeedback} = subscription_params(maps:get(SubsID, ClientSubs)),
            ordsets:union(Acc, Fields)
          end,
          ClientsAcc,
          Subs
        )
      end,
      [],
      ObjectClients
    ),

  case ordsets:is_element('*', SubsFields) of
    true ->
      % A subscription to all fields takes the fields of the pattern
      PatternID = ecomet_object:get_pattern_oid(OID),
      ordsets:from_list(maps:keys(ecomet_pattern:get_fields(PatternID)));
    _->
      SubsFields
  end.