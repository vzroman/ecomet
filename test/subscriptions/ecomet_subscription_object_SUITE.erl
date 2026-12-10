
-module(ecomet_subscription_object_SUITE).

-include_lib("ecomet.hrl").
-include_lib("ecomet_test.hrl").
-include_lib("ecomet_subscription.hrl").

-define(NAME(N),list_to_atom("ecomet_subscription_object_"++integer_to_list(N))).
-define(WORKER(OID), ?NAME(erlang:phash2(OID, ecomet_subscription_pool:get_size()))).

%% API
-export([
  all/0,
  groups/0,
  init_per_testcase/2,
  end_per_testcase/2,
  init_per_group/2,
  end_per_group/2,
  init_per_suite/1,
  end_per_suite/1
]).

-export([
  not_exists_test/1,
  subscribe_not_authorized_test/1,
  object_subscribe_test/1,
  object_stateless_test/1,
  object_stateless_not_exists_test/1,
  object_no_feedback_test/1,
  object_light_update_test/1,
  object_light_update_args_test/1,
  object_delete_test/1,
  object_update_rights_test/1,
  object_update_rights_logout_test/1,
  query_subscribe_test/1,
  query_cross_storage_test/1,
  query_additive_membership_test/1,
  query_simultaneous_add_overlap_refcount_test/1,
  query_multi_subscriptions_per_client_test/1,
  query_same_test/1,
  query_different_fields_test/1,
  query_add_remove_client_test/1,
  query_join_test/1,
  query_light_update_test/1,
  query_update_not_cached_test/1,
  query_create_fields_test/1,
  query_all_fields_test/1,
  query_path_test/1,
  query_read_error_test/1,
  query_delete_test/1,
  query_stateless_test/1,
  query_no_feedback_test/1,
  query_update_rights_test/1,
  query_update_rights_keep_access_test/1,
  query_rights_test/1,
  query_rights_read_error_test/1,
  query_update_rights_membership_test/1,
  query_update_rights_multi_subscriptions_test/1,
  query_update_rights_object_subscription_test/1,
  query_lifecycle_test/1,
  query_client_down_wait_test/1,
  query_memory_test/1,
  query_group_by_workers_test/1,
  query_init_not_exists_test/1,
  query_init_not_exists_stateless_test/1,
  query_async_init_test/1,
  query_async_cancel_test/1,
  query_wait_test/1,
  verify_object_update_test/1,
  verify_object_refresh_test/1,
  verify_object_delete_test/1,
  verify_object_rights_test/1,
  verify_query_add_test/1,
  verify_query_delete_test/1,
  verify_query_rights_test/1,
  verify_noop_test/1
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

% The query in the query server until it gets its initial set
-record(init_query,{
  key,
  index,
  conditions,
  subs,
  pid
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


all()->
  [
    not_exists_test,
    subscribe_not_authorized_test,
    {group,object_subscribe},
    {group,query_subscribe},
    {group,verification}
  ].

groups()->
  [
    {object_subscribe,
      [sequence],
      [
        object_subscribe_test,
        object_stateless_test,
        object_stateless_not_exists_test,
        object_no_feedback_test,
        object_light_update_test,
        object_light_update_args_test,
        object_delete_test,
        object_update_rights_test,
        object_update_rights_logout_test
      ]
    },
    {query_subscribe,
      [sequence],
      [
        query_subscribe_test,
        query_cross_storage_test,
        query_additive_membership_test,
        query_simultaneous_add_overlap_refcount_test,
        query_multi_subscriptions_per_client_test,
        query_same_test,
        query_different_fields_test,
        query_add_remove_client_test,
        query_join_test,
        query_light_update_test,
        query_update_not_cached_test,
        query_create_fields_test,
        query_all_fields_test,
        query_path_test,
        query_read_error_test,
        query_delete_test,
        query_stateless_test,
        query_no_feedback_test,
        query_update_rights_test,
        query_update_rights_keep_access_test,
        query_rights_test,
        query_rights_read_error_test,
        query_update_rights_membership_test,
        query_update_rights_multi_subscriptions_test,
        query_update_rights_object_subscription_test,
        query_lifecycle_test,
        query_client_down_wait_test,
        query_memory_test,
        query_group_by_workers_test,
        query_init_not_exists_test,
        query_init_not_exists_stateless_test,
        query_async_init_test,
        query_async_cancel_test,
        query_wait_test
      ]
    },
    {verification,
      [sequence],
      [
        verify_object_update_test,
        verify_object_refresh_test,
        verify_object_delete_test,
        verify_object_rights_test,
        verify_query_add_test,
        verify_query_delete_test,
        verify_query_rights_test,
        verify_noop_test
      ]
    }
  ].

init_per_suite(Config)->
  ?BACKEND_INIT(),
  SuitePID=?SUITE_PROCESS_START(),

  ecomet:dirty_login(<<"system">>),

  P1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"p1">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.pattern">>),
    <<".folder">> => ?OID(<<"/root/.patterns">>),
    <<"parent_pattern">> => ?OID(<<"/root/.patterns/.object">>)
  })),

  ecomet:create_object(#{
    <<".name">> => <<"f1">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.field">>),
    <<".folder">> => P1,
    <<"type">> => string,
    <<"index">> => [simple,'3gram']
  }),

  ecomet:create_object(#{
    <<".name">> => <<"f2">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.field">>),
    <<".folder">> => P1,
    <<"type">> => string,
    <<"index">> => [simple,'3gram']
  }),

  ecomet:create_object(#{
    <<".name">> => <<"f3">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.field">>),
    <<".folder">> => P1,
    <<"type">> => integer,
    <<"index">> => [simple]
  }),

  ecomet:create_object(#{
    <<".name">> => <<"f4">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.field">>),
    <<".folder">> => P1,
    <<"parent_pattern">> => ?OID(<<"/root/.patterns/.object">>),
    <<"type">> => string,
    <<"index">> => none
  }),

  ecomet:create_object(#{
    <<".name">> => <<"f5">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.field">>),
    <<".folder">> => P1,
    <<"parent_pattern">> => ?OID(<<"/root/.patterns/.object">>),
    <<"type">> => integer,
    <<"index">> => none
  }),

  ecomet:create_object(#{
    <<".name">> => <<"f6">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.field">>),
    <<".folder">> => P1,
    <<"type">> => integer,
    <<"storage">> => ram,
    <<"index">> => [simple]
  }),

  F1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"F1">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  UG1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"user_group1">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.usergroup">>),
    <<".folder">> => ?OID(<<"/root/.usergroups">>)
  })),

  UG2 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"user_group2">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.usergroup">>),
    <<".folder">> => ?OID(<<"/root/.usergroups">>)
  })),

  U1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"user1">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.user">>),
    <<".folder">> => ?OID(<<"/root/.users">>),
    <<"usergroups">> => [UG1],
    <<"password">> => <<"test">>
  })),

  U2 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"user2">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.user">>),
    <<".folder">> => ?OID(<<"/root/.users">>),
    <<"usergroups">> => [UG2],
    <<"password">> => <<"test">>
  })),

  [
    {suite_pid,SuitePID},
    {p1,P1},
    {f1,F1},
    {ug1,UG1},
    {ug2,UG2},
    {u1,U1},
    {u2,U2}
    |Config
  ].

end_per_suite(Config)->
  ?SUITE_PROCESS_STOP(?GET(suite_pid,Config)),
  ?BACKEND_STOP(),
  ok.

init_per_group(_,Config)->
  Config.

end_per_group(_,_Config)->
  ok.

init_per_testcase(_,Config)->
  Config.

end_per_testcase(_,_Config)->
  catch meck:unload(),
  % A failed case must not leave the query server suspended
  catch sys:resume(ecomet_subscription_query),
  ok.

%--------------------------------------------------------------
% Set bit
%--------------------------------------------------------------
not_exists_test(_Config)->

  State0 = #state{
    objects = #{},
    clients = #{},
    queries = #{}
  },

  AllWorkers = [whereis(?NAME(N)) || N <-ecomet_subscription_pool:get_workers()],
  [?assertEqual(State0, sys:get_state(W)) || W <- AllWorkers],

  Self = self(),

  Subscribe0 = #subscribe{
    id = id1,
    client = Self,
    rights = is_admin,
    dbs = [root],
    read = fun maps:with/2,
    deps = [<<"f1">>,<<"f2">>],
    conditions = undefined,
    params = #{
      stateless => false,
      no_feedback => false
    }
  },

  % add subscription to not existing object
  NotExistsOID = {3,99999999999},
  ?assertThrow(
    {not_exists, NotExistsOID},
    ecomet_subscription_object:subscribe(Subscribe0#subscribe{
      conditions = NotExistsOID
    })
  ),
  [?assertEqual(State0, sys:get_state(W)) || W <- AllWorkers],

  % add subscription to invalid oid
  InvalidOID = {999999999999,3},
  ?assertThrow(
    {not_exists, InvalidOID},
    ecomet_subscription_object:subscribe(Subscribe0#subscribe{
      conditions = InvalidOID
    })
  ),
  [?assertEqual(State0, sys:get_state(W)) || W <- AllWorkers],

  ok.

% The client must be logged in. The check is common for all the types of subscriptions
subscribe_not_authorized_test(Config)->
  P1 = ?GET(p1,Config),
  F1 = ?GET(f1,Config),

  ecomet:dirty_login(<<"system">>),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"subscribe_not_authorized_test">>,
    <<".pattern">> => P1,
    <<".folder">> => F1,
    <<"f1">> => <<"subscribe_not_authorized_test f1 value">>
  })),

  AllWorkers = [whereis(?NAME(N)) || N <-ecomet_subscription_pool:get_workers()],
  States0 = [sys:get_state(W) || W <- AllWorkers],
  QueryState0 = sys:get_state(ecomet_subscription_query),

  % The client has no user context
  Client = spawn(fun()-> timer:sleep(infinity) end),

  [ ?assertThrow(
      {client_not_authorized, Client},
      ecomet_query:subscribe(
        id1,
        [root],
        [<<"f1">>],
        Conditions,
        #{
          stateless => false,
          no_feedback => false,
          client => Client
        }
      )
    ) || Conditions <- [
      % Object subscriptions
      {<<".oid">>,'=',O},
      {<<".path">>,'=',<<"/root/F1/subscribe_not_authorized_test">>},
      % Query subscription
      {<<"f1">>,'=',<<"subscribe_not_authorized_test f1 value">>}
    ]],

  % The default client is the calling process
  Self = self(),
  Caller = spawn(fun()->
    Self ! {self(), catch ecomet_query:subscribe(id1, [root], [<<"f1">>], {<<".oid">>,'=',O})}
  end),
  ?assertEqual(
    {client_not_authorized, Caller},
    from_client(Caller, 1000)
  ),

  % No subscriptions are created
  ?assertEqual(States0, [sys:get_state(W) || W <- AllWorkers]),
  ?assertEqual(QueryState0, sys:get_state(ecomet_subscription_query)),

  exit(Client, kill),

  ok.

object_subscribe_test(Config) ->
  P1 = ?GET(p1,Config),
  F1 = ?GET(f1,Config),

  ecomet:dirty_login(<<"system">>),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F1,
    <<"f1">> => <<"object1 f1 value">>,
    <<"f2">> => <<"object1 f2 value">>,
    <<"f3">> => 1
  })),

  Client1 = start_client(<<"system">>),
  timer:sleep(100),

  {F1_F2, ReadF1F2} = ecomet_query:compile_subscribe_read(
    [<<"f1">>,<<"f2">>],
    undefined
  ),

  Subscribe1 = #subscribe{
    id = id1,
    client = Client1,
    rights = is_admin,
    dbs = [db1],
    read = ReadF1F2,
    deps = F1_F2,
    conditions = O,
    params = #{
      stateless => false,
      no_feedback => false
    }
  },

  ok = ecomet_subscription_object:subscribe(Subscribe1),

  ?SUBSCRIPTION(id1,create,O,Fields1) = from_client(Client1),
  ?assertEqual(
    #{
      <<"f1">> => <<"object1 f1 value">>,
      <<"f2">> => <<"object1 f2 value">>
    },
    Fields1
  ),

  W1 = whereis(?WORKER(O)),
  W1_State1 = sys:get_state(W1),
  ?LOGDEBUG("W1_State1 ~p",[W1_State1]),

  #state{
    objects = W1_S1_Objects,
    clients = W1_S1_Clients,
    queries = #{}
  } = W1_State1,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          }
        }
      }
    },
    W1_S1_Objects
  ),

  #{
    Client1 := #client{
      monitor = W1_S1_C1_MRef
    }
  } = W1_S1_Clients,

  ?assertEqual(
    #{
      Client1 => #client{
        monitor = W1_S1_C1_MRef,
        rights = is_admin,
        subs = #{
          id1 => #o_sub{
            fields = F1_F2,
            read = ReadF1F2,
            no_feedback = false,
            oid = O
          }
        }
      }
    },
    W1_S1_Clients
  ),

  {monitors, W1_S1_Monitors} = erlang:process_info(W1, monitors),
  ?assertEqual(true, lists:member({process,Client1}, W1_S1_Monitors)),

  %-------------------Client 2--------------------------------------
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  {F2_F3, ReadF2F3} = ecomet_query:compile_subscribe_read(
    [<<"f2">>,<<"f3">>],
    fun ecomet:to_string/2
  ),

  ok = ecomet_subscription_object:subscribe(Subscribe1#subscribe{
    client = Client2,
    read = ReadF2F3,
    deps = F2_F3
  }),

  ?SUBSCRIPTION(id1,create,O,Fields23) = from_client(Client2),
  ?assertEqual(
    #{
      <<"f2">> => <<"object1 f2 value">>,
      <<"f3">> => <<"1">>
    },
    Fields23
  ),

  W1_State2 = sys:get_state(W1),
  ?LOGDEBUG("W1_State2 ~p",[W1_State2]),

  #state{
    objects = W1_S2_Objects,
    clients = W1_S2_Clients,
    queries = #{}
  } = W1_State2,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id1 => true}
          }
        }
      }
    },
    W1_S2_Objects
  ),

  #{
    Client2 := #client{
      monitor = W1_S2_C2_MRef
    }
  } = W1_S2_Clients,

  ?assertEqual(
    #{
      Client1 => #client{
        monitor = W1_S1_C1_MRef,
        rights = is_admin,
        subs = #{
          id1 => #o_sub{
            fields = F1_F2,
            read = ReadF1F2,
            no_feedback = false,
            oid = O
          }
        }
      },
      Client2 => #client{
        monitor = W1_S2_C2_MRef,
        rights = is_admin,
        subs = #{
          id1 => #o_sub{
            fields = F2_F3,
            read = ReadF2F3,
            no_feedback = false,
            oid = O
          }
        }
      }
    },
    W1_S2_Clients
  ),

  {monitors, W1_S2_Monitors} = erlang:process_info(W1, monitors),
  ?assertEqual(true, lists:member({process,Client1}, W1_S2_Monitors)),
  ?assertEqual(true, lists:member({process,Client2}, W1_S2_Monitors)),

  %-------------------Client 2 subscription 2-------------------------
  {F1_F3, ReadF1F3} = ecomet_query:compile_subscribe_read(
    [<<"f1">>,<<"f3">>],
    undefined
  ),

  ok = ecomet_subscription_object:subscribe(Subscribe1#subscribe{
    id = id2,
    client = Client2,
    read = ReadF1F3,
    deps = F1_F3,
    params = #{
      stateless => true,
      no_feedback => true
    }
  }),

  message_timeout = from_client(Client2, 2000),

  W1_State3 = sys:get_state(W1),
  ?LOGDEBUG("W1_State3 ~p",[W1_State3]),

  #state{
    objects = W1_S3_Objects,
    clients = W1_S3_Clients,
    queries = #{}
  } = W1_State3,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id1 => true, id2 => true}
          }
        }
      }
    },
    W1_S3_Objects
  ),

  ?assertEqual(
    #{
      Client1 => #client{
        monitor = W1_S1_C1_MRef,
        rights = is_admin,
        subs = #{
          id1 => #o_sub{
            fields = F1_F2,
            read = ReadF1F2,
            no_feedback = false,
            oid = O
          }
        }
      },
      Client2 => #client{
        monitor = W1_S2_C2_MRef,
        rights = is_admin,
        subs = #{
          id1 => #o_sub{
            fields = F2_F3,
            read = ReadF2F3,
            no_feedback = false,
            oid = O
          },
          id2 => #o_sub{
            fields = F1_F3,
            read = ReadF1F3,
            no_feedback = true,
            oid = O
          }
        }
      }
    },
    W1_S3_Clients
  ),

  %-------------------------update object-------------------------------
  client_run(
    Client2,
    fun()->
      ecomet:edit_object(
        ecomet:open(O),
        #{
          <<"f3">> => 2
        }
      )
    end
  ),

  ?LOGDEBUG("check updates"),
  message_timeout = from_client(Client1, 2000),
  ?assertEqual(
    ?SUBSCRIPTION(id1, update, O, #{ <<"f3">> => <<"2">> }),
    from_client(Client2, 2000)
  ),

  % No notification by id2 because it's no_feedback = true
  message_timeout = from_client(Client2, 2000),

  W1_State4 = sys:get_state(W1),
  ?LOGDEBUG("W1_State4 ~p",[W1_State4]),

  #state{
    objects = W1_S4_Objects,
    clients = W1_S4_Clients,
    queries = #{}
  } = W1_State4,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id1 => true, id2 => true}
          }
        }
      }
    },
    W1_S4_Objects
  ),

  ?assertEqual(
    W1_S3_Clients,
    W1_S4_Clients
  ),

  %----------------------------------unsubscribe-----------------------------------
  ok = ecomet_subscription_object:unsubscribe(Client2, id1),
  timer:sleep(100),

  W1_State5 = sys:get_state(W1),
  ?LOGDEBUG("W1_State5 ~p",[W1_State5]),

  #state{
    objects = W1_S5_Objects,
    clients = W1_S5_Clients,
    queries = #{}
  } = W1_State5,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id2 => true}
          }
        }
      }
    },
    W1_S5_Objects
  ),

  ?assertEqual(
    #{
      Client1 => #client{
        monitor = W1_S1_C1_MRef,
        rights = is_admin,
        subs = #{
          id1 => #o_sub{
            fields = F1_F2,
            read = ReadF1F2,
            no_feedback = false,
            oid = O
          }
        }
      },
      Client2 => #client{
        monitor = W1_S2_C2_MRef,
        rights = is_admin,
        subs = #{
          id2 => #o_sub{
            fields = F1_F3,
            read = ReadF1F3,
            no_feedback = true,
            oid = O
          }
        }
      }
    },
    W1_S5_Clients
  ),

  {monitors, W1_S5_Monitors} = erlang:process_info(W1, monitors),
  ?assertEqual(true, lists:member({process,Client1}, W1_S5_Monitors)),
  ?assertEqual(true, lists:member({process,Client2}, W1_S5_Monitors)),

  %-------------------remove client-----------------------------------
  ok = ecomet_subscription_object:unsubscribe(Client1, id1),
  timer:sleep(100),

  W1_State6 = sys:get_state(W1),
  ?LOGDEBUG("W1_State6 ~p",[W1_State6]),

  #state{
    objects = W1_S6_Objects,
    clients = W1_S6_Clients,
    queries = #{}
  } = W1_State6,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client2 => #o_client{
            access = true,
            subs = #{id2 => true}
          }
        }
      }
    },
    W1_S6_Objects
  ),

  ?assertEqual(
    #{
      Client2 => #client{
        monitor = W1_S2_C2_MRef,
        rights = is_admin,
        subs = #{
          id2 => #o_sub{
            fields = F1_F3,
            read = ReadF1F3,
            no_feedback = true,
            oid = O
          }
        }
      }
    },
    W1_S6_Clients
  ),

  {monitors, W1_S6_Monitors} = erlang:process_info(W1, monitors),
  ?assertEqual(false, lists:member({process,Client1}, W1_S6_Monitors)),
  ?assertEqual(true, lists:member({process,Client2}, W1_S6_Monitors)),

  exit(Client1, stop),

  %------------------remove all clients------------------------------
  exit(Client2, stop),
  timer:sleep(100),

  ?assertEqual(
    #state{
      objects = #{},
      clients = #{},
      queries = #{}
    },
    sys:get_state(W1)
  ),

  {monitors, W1_S7_Monitors} = erlang:process_info(W1, monitors),
  ?assertEqual(false, lists:member({process,Client2}, W1_S7_Monitors)),

  ok.

object_stateless_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object_stateless_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"stateless_test f1 value">>,
    <<"f2">> => <<"stateless_test f2 value">>,
    <<"f3">> => 23
  })),

  Client1 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"stateless_test f1 value">>,
        <<"f2">> => <<"stateless_test f2 value">>
      }
    ),
    from_client(Client1)
  ),

  ok = ecomet_query:subscribe(
    id2,
    [root],
    [<<"f3">>],
    {<<".oid">>,'=',O},
    #{
      stateless => true,
      no_feedback => false,
      client => Client1
    }
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client1, 1000)
  ),

  exit(Client1, stop),
  timer:sleep(100),

  ok.

% The stateless subscription doesn't need the actual state of the object, it is accepted
% even if there is no such object. The worker doesn't check it, for the admin it reads nothing
object_stateless_not_exists_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object_stateless_not_exists_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"stateless_not_exists_test f1 value">>
  })),

  ok = ecomet:delete_object(ecomet:open(O)),

  W = whereis(?WORKER(O)),
  State0 = sys:get_state(W),

  Client1 = start_client(<<"system">>),
  timer:sleep(100),

  Subscribe =
    fun(Stateless)->
      ecomet_query:subscribe(
        id1,
        [root],
        [<<"f1">>],
        {<<".oid">>,'=',O},
        #{
          stateless => Stateless,
          no_feedback => false,
          client => Client1
        }
      )
    end,

  meck:new(ecomet_object, [passthrough]),

  % The subscription that is not stateless needs the object, the worker checks it
  ?assertThrow({not_exists, O}, Subscribe(false)),

  ?assertEqual([{exists, [O]}], worker_reads(W)),
  ?assertEqual(State0, sys:get_state(W)),

  meck:reset(ecomet_object),

  % The stateless subscription is accepted
  ?assertEqual(ok, Subscribe(true)),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], worker_reads(W)),

  meck:unload(ecomet_object),

  #state{
    objects = Objects1
  } = sys:get_state(W),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O, Objects1)
  ),

  exit(Client1, stop),
  timer:sleep(100),

  ?assertEqual(State0, sys:get_state(W)),

  ok.

object_no_feedback_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object_no_feedback_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"object_no_feedback_test f1 value">>,
    <<"f2">> => <<"object_no_feedback_test f2 value">>,
    <<"f3">> => 34
  })),

  %-------------------no_feedback = false-------------------------
  Client1 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"object_no_feedback_test f1 value">>,
        <<"f2">> => <<"object_no_feedback_test f2 value">>
      }
    ),
    from_client(Client1)
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<"f1">> => <<"object_no_feedback_test f1 value 2">>
  }),
  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f1">> => <<"object_no_feedback_test f1 value 2">>
      }
    ),
    from_client(Client1)
  ),

  client_run(
    Client1,
    fun()->
      ecomet:edit_object(ecomet:open(O),#{
        <<"f2">> => <<"object_no_feedback_test f2 value 2">>
      })
    end
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f2">> => <<"object_no_feedback_test f2 value 2">>
      }
    ),
    from_client(Client1)
  ),

  %-------------------no_feedback = true-------------------------
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => true,
      client => Client2
    }
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"object_no_feedback_test f1 value 2">>,
        <<"f2">> => <<"object_no_feedback_test f2 value 2">>
      }
    ),
    from_client(Client2)
  ),

  client_run(
    Client1,
    fun()->
      ecomet:edit_object(ecomet:open(O),#{
        <<"f2">> => <<"object_no_feedback_test f2 value 3">>
      })
    end
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f2">> => <<"object_no_feedback_test f2 value 3">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f2">> => <<"object_no_feedback_test f2 value 3">>
      }
    ),
    from_client(Client2)
  ),

  client_run(
    Client2,
    fun()->
      ecomet:edit_object(ecomet:open(O),#{
        <<"f1">> => <<"object_no_feedback_test f1 value 3">>
      })
    end
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f1">> => <<"object_no_feedback_test f1 value 3">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  exit(Client1, stop),
  exit(Client2, stop),

  timer:sleep(100),

  ok.

% The commit that changes no indexed field carries only the fields that it changes.
% The subscriptions take the values from the commit: the worker doesn't read the object
% and has nothing to keep, its state stays as it was before the commit
object_light_update_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object_light_update_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"object_light_update_test f1 value">>,
    <<"f4">> => <<"object_light_update_test f4 value">>,
    <<"f5">> => 45
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f4">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f5">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),

  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        create,
        O,
        #{
          <<"f1">> => <<"object_light_update_test f1 value">>,
          <<"f4">> => <<"object_light_update_test f4 value">>
        }
      )
    ],
    client_messages(Client1)
  ),
  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O, #{ <<"f5">> => 45 })],
    client_messages(Client2)
  ),

  State1 = sys:get_state(W),

  meck:new(ecomet_object, [passthrough]),

  %-------------------the field of one subscription----------------------
  ecomet:edit_object(ecomet:open(O), #{
    <<"f4">> => <<"object_light_update_test f4 value 2">>
  }),

  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        update,
        O,
        #{
          <<"f4">> => <<"object_light_update_test f4 value 2">>
        }
      )
    ],
    client_messages(Client1)
  ),
  ?assertEqual([], client_messages(Client2)),

  % The value comes with the commit, the worker has not read the object
  ?assertEqual([], worker_reads(W)),
  ?assertEqual(State1, sys:get_state(W)),

  %-------------------the fields of the both subscriptions---------------
  ecomet:edit_object(ecomet:open(O), #{
    <<"f4">> => <<"object_light_update_test f4 value 3">>,
    <<"f5">> => 56
  }),

  % Each subscription gets only its own fields
  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        update,
        O,
        #{
          <<"f4">> => <<"object_light_update_test f4 value 3">>
        }
      )
    ],
    client_messages(Client1)
  ),
  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O, #{ <<"f5">> => 56 })],
    client_messages(Client2)
  ),

  ?assertEqual([], worker_reads(W)),
  ?assertEqual(State1, sys:get_state(W)),

  meck:unload(ecomet_object),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

% The field of the subscription takes several arguments, the commit changes one of them.
% The commit that changes no indexed field doesn't carry the others, the worker reads them
% from the storage. It is one read for all the fields of the notification
object_light_update_args_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object_light_update_args_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f4">> => <<"f4 value">>,
    <<"f5">> => 56
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"system">>),
  timer:sleep(100),

  % The value of such a field is the list of its arguments
  Args = fun(Values)-> Values end,

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [
      {<<"f4 f5">>, {Args, [<<"f4">>, <<"f5">>]}},
      {<<"f4 f1">>, {Args, [<<"f4">>, <<"f1">>]}}
    ],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        create,
        O,
        #{
          <<"f4 f5">> => [<<"f4 value">>, 56],
          <<"f4 f1">> => [<<"f4 value">>, <<"f1 value">>]
        }
      )
    ],
    client_messages(Client1)
  ),

  State1 = sys:get_state(W),

  meck:new(ecomet_object, [passthrough]),

  %-------------------the argument of the both fields--------------------
  ecomet:edit_object(ecomet:open(O), #{ <<"f4">> => <<"f4 value 2">> }),

  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        update,
        O,
        #{
          <<"f4 f5">> => [<<"f4 value 2">>, 56],
          <<"f4 f1">> => [<<"f4 value 2">>, <<"f1 value">>]
        }
      )
    ],
    client_messages(Client1)
  ),

  % The arguments that the commit doesn't carry are read at once
  ?assertEqual(
    [{read_fields, [ecomet_object:construct(O), [<<"f1">>, <<"f5">>]]}],
    worker_reads(W)
  ),

  meck:reset(ecomet_object),

  %-------------------the argument of one field--------------------------
  ecomet:edit_object(ecomet:open(O), #{ <<"f5">> => 67 }),

  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O, #{ <<"f4 f5">> => [<<"f4 value 2">>, 67] })],
    client_messages(Client1)
  ),

  % The other field is not affected, its arguments are not read
  ?assertEqual(
    [{read_fields, [ecomet_object:construct(O), [<<"f4">>]]}],
    worker_reads(W)
  ),

  meck:reset(ecomet_object),

  %-------------------all the arguments of a field-----------------------
  ecomet:edit_object(ecomet:open(O), #{
    <<"f4">> => <<"f4 value 3">>,
    <<"f5">> => 78
  }),

  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        update,
        O,
        #{
          <<"f4 f5">> => [<<"f4 value 3">>, 78],
          <<"f4 f1">> => [<<"f4 value 3">>, <<"f1 value">>]
        }
      )
    ],
    client_messages(Client1)
  ),

  % Only the argument that the commit doesn't carry is read
  ?assertEqual(
    [{read_fields, [ecomet_object:construct(O), [<<"f1">>]]}],
    worker_reads(W)
  ),

  meck:unload(ecomet_object),

  % The worker keeps nothing of what it has read
  ?assertEqual(State1, sys:get_state(W)),

  exit(Client1, stop),
  timer:sleep(100),

  ok.

object_delete_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object_delete_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"object_delete_test f1 value">>,
    <<"f2">> => <<"object_delete_test f2 value">>,
    <<"f3">> => 34
  })),

  Client1 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"object_delete_test f1 value">>,
        <<"f2">> => <<"object_delete_test f2 value">>
      }
    ),
    from_client(Client1)
  ),

  W = whereis(?WORKER(?OID(O))),

  W_State1 = sys:get_state(W),
  ?LOGDEBUG("W_State1 ~p",[W_State1]),

  #state{
    objects = W_S1_Objects,
    clients = W_S1_Clients,
    queries = #{}
  } = W_State1,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          }
        }
      }
    },
    W_S1_Objects
  ),

  #{
    Client1 := #client{
      subs = W_S1_C1_Subs
    }
  } = W_S1_Clients,


  ?assertEqual(
    [id1],
    maps:keys(W_S1_C1_Subs)
  ),

  {monitors, W_S1_Monitors} = erlang:process_info(W, monitors),
  ?assertEqual(true, lists:member({process,Client1}, W_S1_Monitors)),

  ok = ecomet:delete_object(ecomet:open(O)),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      delete,
      O,
      #{}
    ),
    from_client(Client1)
  ),

  W_State2 = sys:get_state(W),
  ?LOGDEBUG("W_State2 ~p",[W_State2]),

  ?assertEqual(
    #state{
      objects = #{},
      clients = #{},
      queries = #{}
    },
    W_State2
  ),


  exit(Client1, stop),
  timer:sleep(100),

  ok.

object_update_rights_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),


  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object_update_rights_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 34
  })),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value">>,
        <<"f2">> => <<"f2 value">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  W = whereis(?WORKER(?OID(O))),

  W_State1 = sys:get_state(W),
  ?LOGDEBUG("W_State1 ~p",[W_State1]),

  #state{
    objects = W_S1_Objects,
    clients = _W_S1_Clients,
    queries = #{}
  } = W_State1,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = false,
            subs = #{id1 => true}
          }
        }
      }
    },
    W_S1_Objects
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [],
    <<"f1">> => <<"f1 value 2">>
  }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      delete,
      O,
      #{}
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  W_State2 = sys:get_state(W),
  ?LOGDEBUG("W_State2 ~p",[W_State2]),

  #state{
    objects = W_S2_Objects,
    clients = _W_S2_Clients,
    queries = #{}
  } = W_State2,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = false,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = false,
            subs = #{id1 => true}
          }
        }
      }
    },
    W_S2_Objects
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG2],
    <<"f2">> => <<"f2 value 2">>
  }),

  ?assertEqual(
    message_timeout,
    from_client(Client1, 1000)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value 2">>,
        <<"f2">> => <<"f2 value 2">>
      }
    ),
    from_client(Client2)
  ),

  W_State3 = sys:get_state(W),
  ?LOGDEBUG("W_State3 ~p",[W_State3]),

  #state{
    objects = W_S3_Objects,
    clients = _W_S3_Clients,
    queries = #{}
  } = W_State3,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = false,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id1 => true}
          }
        }
      }
    },
    W_S3_Objects
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

% The rights of a client are fixed for the life of its process. The worker takes them
% from the first subscription of the client and doesn't ask for them again.
% The client that has lost its user context keeps the access to the object
object_update_rights_logout_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),
  U1 = ?GET(u1,Config),
  U2 = ?GET(u2,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object_update_rights_logout_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1, UG2],
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  timer:sleep(100),

  [ ok = ecomet_query:subscribe(
      id1,
      [root],
      [<<"f1">>, <<"f2">>],
      {<<".oid">>,'=',O},
      #{
        stateless => false,
        no_feedback => false,
        client => Client
      }
    ) || Client <- [Client1, Client2] ],

  Create = ?SUBSCRIPTION(
    id1,
    create,
    O,
    #{
      <<"f1">> => <<"f1 value">>,
      <<"f2">> => <<"f2 value">>
    }
  ),
  ?assertEqual([Create], client_messages(Client1)),
  ?assertEqual([Create], client_messages(Client2)),

  ok = client_run(Client1, fun()-> ecomet_user:logout() end),
  ?assertEqual({error, user_undefined}, ecomet_user:get_user_rights(Client1)),

  % Client1 is not logged in any more but the worker checks it by the rights it has
  % subscribed with, by them it's still a member of the read groups
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG1, UG2, U2],
    <<"f1">> => <<"f1 value 2">>
  }),

  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O, #{ <<"f1">> => <<"f1 value 2">> })],
    client_messages(Client1)
  ),

  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O, #{ <<"f1">> => <<"f1 value 2">> })],
    client_messages(Client2)
  ),

  #state{
    objects = #{
      O := #object{
        clients = ObjectClients
      }
    },
    clients = #{
      Client1 := #client{
        rights = Rights1
      }
    }
  } = sys:get_state(W),

  % The logout has not changed the rights of the client in the worker
  ?assertEqual(ordsets:from_list([U1, UG1]), Rights1),

  ?assertEqual(
    #{
      Client1 => #o_client{
        access = true,
        subs = #{id1 => true}
      },
      Client2 => #o_client{
        access = true,
        subs = #{id1 => true}
      }
    },
    ObjectClients
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

query_subscribe_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_subscribe_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12
  })),

  O2 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object2">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 23
  })),

  W1 = whereis(?WORKER(?OID(O1))),
  W2 = whereis(?WORKER(?OID(O2))),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f1">>,'=',<<"f1 value">>},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f2">>, <<"f3">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f1">>,'=',<<"f1 value">>},
      {<<"f3">>,'=',23}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O1,
      #{
        <<"f1">> => <<"f1 value">>,
        <<"f2">> => <<"f2 value">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client1, 1000)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O2,
      #{
        <<"f2">> => <<"f2 value">>,
        <<"f3">> => 23
      }
    ),
    from_client(Client2)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  [Q1_ref] = ecomet_subscription_query:find(
    #{
      action => create,
      db => root,
      tags => ?NEW_SET([
        {<<".folder">>,F,simple},
        {<<"f1">>,<<"f1 value">>,simple},
        {<<"f3">>,12,simple}
      ])
    }
  ),

  [Q2_ref] = ecomet_subscription_query:find(
    #{
      action => create,
      db => root,
      tags => ?NEW_SET([
        {<<".folder">>,F,simple},
        {<<"f1">>,<<"f1 value">>,simple},
        {<<"f3">>,23,simple}
      ])
    }
  ),

  [ begin
      ?LOGDEBUG("check state worker ~p",[N]),
      W = whereis(?NAME(N)),
      S = sys:get_state(W),
      ?LOGDEBUG("worker ~p State1 ~p",[N,S]),
      #state{
        clients = Clients,
        queries = Queries
      } = S,

      #{
        Q1_ref := #query{
          conditions = {'AND',[
            {<<".folder">>,'=',F},
            {<<"f1">>,'=',<<"f1 value">>},
            {<<"f3">>,'=',12}
          ]},
          clients = #{
            Client1 := #{
              id1 := true
            }
          },
          set = Q1_Set
        },
        Q2_ref := #query{
          conditions = {'AND',[
            {<<".folder">>,'=',F},
            {<<"f1">>,'=',<<"f1 value">>},
            {<<"f3">>,'=',23}
          ]},
          clients = #{
            Client2 := #{
              id1 := true
            }
          },
          set = Q2_Set
        }
      } = Queries,

      % Every worker keeps the clients of the queries even if it has no objects for them
      #{
        Client1 := #client{
          rights = is_admin,
          subs = #{
            id1 := #q_sub{
              fields = [<<"f1">>, <<"f2">>],
              read = _,
              no_feedback = false,
              query = Q1_ref
            }
          }
        },
        Client2 := #client{
          rights = is_admin,
          subs = #{
            id1 := #q_sub{
              fields = [<<"f2">>, <<"f3">>],
              read = _,
              no_feedback = false,
              query = Q2_ref
            }
          }
        }
      } = Clients,

      {monitors, Monitors} = erlang:process_info(W, monitors),
      ?assertEqual(true, lists:member({process,Client1}, Monitors)),
      ?assertEqual(true, lists:member({process,Client2}, Monitors)),

      if
        W =:= W1 ->
          ?assertEqual(
            ecomet_resultset:add_oid(O1, ecomet_resultset:new()),
            Q1_Set
          );
        true ->
          ?assertEqual(
            ecomet_resultset:new(),
            Q1_Set
          )
      end,

      if
        W =:= W2 ->
          ?assertEqual(
            ecomet_resultset:add_oid(O2, ecomet_resultset:new()),
            Q2_Set
          );
        true ->
          ?assertEqual(
            ecomet_resultset:new(),
            Q2_Set
          )
      end

    end || N <-ecomet_subscription_pool:get_workers() ],

  W1_State1 = sys:get_state(W1),
  ?LOGDEBUG("W1_State1 ~p",[W1_State1]),

  #state{
    objects = W1_S1_Objects,
    clients = W1_S1_Clients,
    queries = _W1_S1_Queries
  } = W1_State1,

  #{
    Client1 := #client{
      monitor = W1_S1_C1_MRef,
      subs = #{
        id1 := #q_sub{
          read = W1_S1_C1_Read
        }
      }
    },
    Client2 := #client{
      monitor = W1_S1_C2_MRef,
      subs = #{
        id1 := #q_sub{
          read = W1_S1_C2_Read
        }
      }
    }
  } = W1_S1_Clients,

  ?assertEqual(
    #{
      Client1 => #client{
        monitor = W1_S1_C1_MRef,
        rights = is_admin,
        subs = #{
          id1 => #q_sub{
            fields = [<<"f1">>, <<"f2">>],
            read = W1_S1_C1_Read,
            no_feedback = false,
            query = Q1_ref
          }
        }
      },
      Client2 => #client{
        monitor = W1_S1_C2_MRef,
        rights = is_admin,
        subs = #{
          id1 => #q_sub{
            fields = [<<"f2">>, <<"f3">>],
            read = W1_S1_C2_Read,
            no_feedback = false,
            query = Q2_ref
          }
        }
      }
    },
    W1_S1_Clients
  ),

  % The subscription of the query is attached to the object,
  % the worker keeps neither the fields nor the rights of the object
  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O1, W1_S1_Objects)
  ),

  W2_State1 = sys:get_state(W2),
  ?LOGDEBUG("W2_State1 ~p",[W2_State1]),

  #state{
    objects = W2_S1_Objects,
    clients = W2_S1_Clients,
    queries = _W2_S1_Queries
  } = W2_State1,

  #{
    Client1 := #client{
      monitor = W2_S1_C1_MRef,
      subs = #{
        id1 := #q_sub{
          read = W2_S1_C1_Read
        }
      }
    },
    Client2 := #client{
      monitor = W2_S1_C2_MRef,
      subs = #{
        id1 := #q_sub{
          read = W2_S1_C2_Read
        }
      }
    }
  } = W2_S1_Clients,

  ?assertEqual(
    #{
      Client1 => #client{
        monitor = W2_S1_C1_MRef,
        rights = is_admin,
        subs = #{
          id1 => #q_sub{
            fields = [<<"f1">>, <<"f2">>],
            read = W2_S1_C1_Read,
            no_feedback = false,
            query = Q1_ref
          }
        }
      },
      Client2 => #client{
        monitor = W2_S1_C2_MRef,
        rights = is_admin,
        subs = #{
          id1 => #q_sub{
            fields = [<<"f2">>, <<"f3">>],
            read = W2_S1_C2_Read,
            no_feedback = false,
            query = Q2_ref
          }
        }
      }
    },
    W2_S1_Clients
  ),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O2),
      clients = #{
        Client2 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O2, W2_S1_Objects)
  ),

  %------------------add new object-----------------------------------
  O3 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object3">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12
  })),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O3,
      #{
        <<"f1">> => <<"f1 value">>,
        <<"f2">> => <<"f2 value">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client1,1000)
  ),

  W3 = whereis(?WORKER(?OID(O3))),
  W3_State2 = sys:get_state(W3),
  ?LOGDEBUG("W3_State2 ~p",[W3_State2]),

  #state{
    objects = W3_S3_Objects,
    clients = _W3_S2_Clients,
    queries = W3_S2_Queries
  } = W3_State2,

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O3),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O3, W3_S3_Objects)
  ),

  #query{
    set = W3_S2_Q1_Set
  } = maps:get(Q1_ref, W3_S2_Queries),

  ?assertEqual(
    true,
    ecomet_resultset:contains(O3, W3_S2_Q1_Set)
  ),

  %-----------------------Object doesn't meet the conditions----------------------------
  ecomet:edit_object(ecomet:open(O1), #{<<"f3">> => 22}),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      delete,
      O1,
      #{}
    ),
    from_client(Client1)
  ),

  W1_State4 = sys:get_state(W1),
  ?LOGDEBUG("W1_State4 ~p",[W1_State4]),

  #state{
    objects = W1_S4_Objects,
    clients = _W1_S4_Clients,
    queries = W1_S4_Queries
  } = W1_State4,

  ?assertEqual(
    undefined,
    maps:get(O1, W1_S4_Objects, undefined)
  ),

  #query{
    set = W1_S4_Q1_Set
  } = maps:get(Q1_ref, W1_S4_Queries),

  ?assertEqual(
    false,
    ecomet_resultset:contains(O1, W1_S4_Q1_Set)
  ),

  ecomet:edit_object(ecomet:open(O1), #{<<"f3">> => 23}),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O1,
      #{
        <<"f2">> => <<"f2 value">>,
        <<"f3">> => 23
      }
    ),
    from_client(Client2)
  ),

  W1_State5 = sys:get_state(W1),
  ?LOGDEBUG("W1_State5 ~p",[W1_State5]),

  #state{
    objects = W1_S5_Objects,
    clients = _W1_S5_Clients,
    queries = W1_S5_Queries
  } = W1_State5,

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client2 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O1, W1_S5_Objects)
  ),

  #query{
    set = W1_S5_Q2_Set
  } = maps:get(Q2_ref, W1_S5_Queries),

  ?assertEqual(
    true,
    ecomet_resultset:contains(O1, W1_S5_Q2_Set)
  ),

  %------------------delete object------------------------------
  ecomet:delete_object(ecomet:open(O1)),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      delete,
      O1,
      #{}
    ),
    from_client(Client2)
  ),

  W1_State6 = sys:get_state(W1),
  ?LOGDEBUG("W1_State6 ~p",[W1_State6]),

  #state{
    objects = W1_S6_Objects,
    clients = _W1_S6_Clients,
    queries = W1_S6_Queries
  } = W1_State6,

  ?assertEqual(
    undefined,
    maps:get(O1, W1_S6_Objects, undefined)
  ),

  #query{
    set = W1_S6_Q2_Set
  } = maps:get(Q2_ref, W1_S6_Queries),

  ?assertEqual(
    false,
    ecomet_resultset:contains(O1, W1_S6_Q2_Set)
  ),

  %------------------------------unsubscribe------------------------------
  ecomet_query:unsubscribe(Client1, id1),
  timer:sleep(100),

  [ begin
      ?LOGDEBUG("check state7 worker ~p",[N]),
      W = whereis(?NAME(N)),
      S = sys:get_state(W),
      ?LOGDEBUG("worker ~p State7 ~p",[N,S]),
      #state{
        clients = Clients,
        queries = Queries
      } = S,

      ?assertEqual(
        false,
        maps:is_key(Q1_ref, Queries)
      ),

      % The client has no subscriptions any more, the worker doesn't keep it
      ?assertEqual(
        [Client2],
        maps:keys(Clients)
      )

    end || N <-ecomet_subscription_pool:get_workers() ],

  exit(Client1, stop),

  exit(Client2, stop),
  timer:sleep(100),

  [ begin
      ?LOGDEBUG("check state8 worker ~p",[N]),
      W = whereis(?NAME(N)),
      S = sys:get_state(W),
      ?LOGDEBUG("worker ~p State8 ~p",[N,S]),
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      } = S

    end || N <-ecomet_subscription_pool:get_workers() ],

  ok.

query_cross_storage_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_cross_storage_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f4">> => <<"f4 value">>
  })),

  Client = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f4">>,':=',<<"f4 value">>},
      {<<"f6">>,'=',1}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client
    }
  ),
  wait_queries(),

  ?assertEqual(
    message_timeout,
    from_client(Client)
  ),

  % RAM-only changes need the unchanged disc fields and tags for membership.
  ecomet:edit_object(ecomet:open(O), #{<<"f6">> => 1}),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value">>
      }
    ),
    from_client(Client)
  ),

  % Disc-only changes need the unchanged RAM tag to retain membership.
  ecomet:edit_object(ecomet:open(O), #{<<"f1">> => <<"f1 value 2">>}),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f1">> => <<"f1 value 2">>
      }
    ),
    from_client(Client)
  ),

  ecomet:edit_object(ecomet:open(O), #{<<"f6">> => none}),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      delete,
      O,
      #{}
    ),
    from_client(Client)
  ),

  exit(Client, stop),
  timer:sleep(100),

  ok.

query_additive_membership_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_additive_membership_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12,
    <<"f4">> => <<"f4 value">>
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  Conditions1 = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f1">>,'=',<<"f1 value">>}
  ]},
  Conditions2 = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',23}
  ]},

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f4">>],
    Conditions1,
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f3">>, <<"f4">>],
    Conditions2,
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f4">> => <<"f4 value">>
      }
    ),
    from_client(Client1)
  ),
  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  #state{
    objects = Objects1,
    queries = Queries1
  } = sys:get_state(W),
  #object{
    clients = ObjectClients1
  } = maps:get(O, Objects1),
  % Only the subscription of the query that the object satisfies is attached to it
  ?assertEqual(
    #{
      Client1 => #o_client{
        access = true,
        subs = #{id1 => true}
      }
    },
    ObjectClients1
  ),

  [Q1_ref] = [
    Ref || {Ref, #query{conditions = QueryConditions}} <- maps:to_list(Queries1),
      QueryConditions =:= Conditions1
  ],
  [Q2_ref] = [
    Ref || {Ref, #query{conditions = QueryConditions}} <- maps:to_list(Queries1),
      QueryConditions =:= Conditions2
  ],

  ecomet:edit_object(ecomet:open(O), #{ <<"f3">> => 23 }),

  ?assertEqual(
    message_timeout,
    from_client(Client1, 1000)
  ),
  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f3">> => 23,
        <<"f4">> => <<"f4 value">>
      }
    ),
    from_client(Client2)
  ),

  #state{
    objects = Objects2,
    clients = Clients2,
    queries = Queries2
  } = sys:get_state(W),
  #object{
    clients = ObjectClients2
  } = maps:get(O, Objects2),

  % The subscriptions of the both queries are attached to the object
  ?assertEqual(
    #{
      Client1 => #o_client{
        access = true,
        subs = #{id1 => true}
      },
      Client2 => #o_client{
        access = true,
        subs = #{id1 => true}
      }
    },
    ObjectClients2
  ),

  ?assertMatch(
    #{
      Client1 := #client{
        subs = #{
          id1 := #q_sub{
            query = Q1_ref
          }
        }
      },
      Client2 := #client{
        subs = #{
          id1 := #q_sub{
            query = Q2_ref
          }
        }
      }
    },
    Clients2
  ),

  #query{
    set = Q1_Set
  } = maps:get(Q1_ref, Queries2),
  #query{
    set = Q2_Set
  } = maps:get(Q2_ref, Queries2),

  ?assertEqual(true, ecomet_resultset:contains(O, Q1_Set)),
  ?assertEqual(true, ecomet_resultset:contains(O, Q2_Set)),

  ecomet:edit_object(ecomet:open(O), #{ <<"f4">> => <<"f4 value 2">> }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f4">> => <<"f4 value 2">>
      }
    ),
    from_client(Client1)
  ),
  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f4">> => <<"f4 value 2">>
      }
    ),
    from_client(Client2)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

query_simultaneous_add_overlap_refcount_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_simultaneous_add_overlap_refcount_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"no">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 0,
    <<"f4">> => <<"shared value">>
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  Format = fun ecomet:to_string/2,
  Conditions1 = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f1">>,'=',<<"yes">>}
  ]},
  Conditions2 = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',1}
  ]},

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f4">>],
    Conditions1,
    #{
      stateless => false,
      no_feedback => false,
      format => Format,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f4">>],
    Conditions2,
    #{
      stateless => false,
      no_feedback => false,
      format => Format,
      client => Client2
    }
  ),
  wait_queries(),

  ?assertEqual(message_timeout, from_client(Client1, 1000)),
  ?assertEqual(message_timeout, from_client(Client2, 1000)),

  #state{
    queries = Queries1
  } = sys:get_state(W),

  [Q1_ref] = [
    Ref || {Ref, #query{conditions = QueryConditions}} <- maps:to_list(Queries1),
      QueryConditions =:= Conditions1
  ],
  [Q2_ref] = [
    Ref || {Ref, #query{conditions = QueryConditions}} <- maps:to_list(Queries1),
      QueryConditions =:= Conditions2
  ],

  ecomet:edit_object(ecomet:open(O), #{
    <<"f1">> => <<"yes">>,
    <<"f3">> => 1
  }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f4">> => <<"shared value">>
      }
    ),
    from_client(Client1)
  ),
  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f4">> => <<"shared value">>
      }
    ),
    from_client(Client2)
  ),

  #state{
    objects = Objects2,
    queries = Queries2
  } = sys:get_state(W),
  #object{
    clients = ObjectClients2
  } = maps:get(O, Objects2),

  % The subscriptions of the both queries are attached to the object
  ?assertEqual(
    #{
      Client1 => #o_client{
        access = true,
        subs = #{id1 => true}
      },
      Client2 => #o_client{
        access = true,
        subs = #{id1 => true}
      }
    },
    ObjectClients2
  ),

  #query{
    set = Q1_Set
  } = maps:get(Q1_ref, Queries2),
  #query{
    set = Q2_Set
  } = maps:get(Q2_ref, Queries2),
  ?assertEqual(true, ecomet_resultset:contains(O, Q1_Set)),
  ?assertEqual(true, ecomet_resultset:contains(O, Q2_Set)),

  ecomet:edit_object(ecomet:open(O), #{
    <<"f1">> => <<"no">>
  }),

  ?assertEqual(
    ?SUBSCRIPTION(id1, delete, O, #{}),
    from_client(Client1)
  ),
  ?assertEqual(message_timeout, from_client(Client2, 1000)),

  #state{
    objects = Objects3,
    queries = Queries3
  } = sys:get_state(W),
  #object{
    clients = ObjectClients3
  } = maps:get(O, Objects3),

  ?assertEqual(
    #{
      Client2 => #o_client{
        access = true,
        subs = #{id1 => true}
      }
    },
    ObjectClients3
  ),

  #query{
    set = Q1_Set3
  } = maps:get(Q1_ref, Queries3),
  #query{
    set = Q2_Set3
  } = maps:get(Q2_ref, Queries3),
  ?assertEqual(false, ecomet_resultset:contains(O, Q1_Set3)),
  ?assertEqual(true, ecomet_resultset:contains(O, Q2_Set3)),

  Client3 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id3,
    [root],
    [<<"f4">>],
    Conditions2,
    #{
      stateless => false,
      no_feedback => false,
      format => Format,
      client => Client3
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id3,
      create,
      O,
      #{
        <<"f4">> => <<"shared value">>
      }
    ),
    from_client(Client3)
  ),

  % The both subscriptions of the query are attached to the object
  #state{
    objects = Objects4
  } = sys:get_state(W),
  #object{
    clients = ObjectClients4
  } = maps:get(O, Objects4),

  ?assertEqual(
    #{
      Client2 => #o_client{
        access = true,
        subs = #{id1 => true}
      },
      Client3 => #o_client{
        access = true,
        subs = #{id3 => true}
      }
    },
    ObjectClients4
  ),

  % Each of them follows the shared field, the subscription of the query
  % that the object has left doesn't
  ecomet:edit_object(ecomet:open(O), #{
    <<"f4">> => <<"shared value 2">>
  }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f4">> => <<"shared value 2">>
      }
    ),
    from_client(Client2)
  ),
  ?assertEqual(
    ?SUBSCRIPTION(
      id3,
      update,
      O,
      #{
        <<"f4">> => <<"shared value 2">>
      }
    ),
    from_client(Client3)
  ),
  ?assertEqual(message_timeout, from_client(Client1, 1000)),

  exit(Client1, stop),
  exit(Client2, stop),
  exit(Client3, stop),
  timer:sleep(100),

  ok.

query_multi_subscriptions_per_client_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_multi_subscriptions_per_client_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12
  })),

  W = whereis(?WORKER(O)),

  Client = start_client(<<"system">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<".name">>,'=',<<"object1">>}
  ]},

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>],
    Conditions,
    #{
      stateless => false,
      no_feedback => false,
      client => Client
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value">>
      }
    ),
    from_client(Client)
  ),

  ok = ecomet_query:subscribe(
    id2,
    [root],
    [<<"f1">>],
    Conditions,
    #{
      stateless => false,
      no_feedback => false,
      client => Client
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id2,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value">>
      }
    ),
    from_client(Client)
  ),

  % The both subscriptions are attached to the object
  #state{
    objects = Objects1
  } = sys:get_state(W),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client => #o_client{
          access = true,
          subs = #{id1 => true, id2 => true}
        }
      }
    },
    maps:get(O, Objects1)
  ),

  ecomet:edit_object(ecomet:open(O), #{
    <<"f1">> => <<"f1 value 2">>
  }),

  UpdateID1 = ?SUBSCRIPTION(
    id1,
    update,
    O,
    #{
      <<"f1">> => <<"f1 value 2">>
    }
  ),
  UpdateID2 = ?SUBSCRIPTION(
    id2,
    update,
    O,
    #{
      <<"f1">> => <<"f1 value 2">>
    }
  ),

  Received1 = from_client(Client, 1000),
  Received2 = from_client(Client, 1000),

  ?assertEqual(
    lists:sort([UpdateID1, UpdateID2]),
    lists:sort([Received1, Received2])
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client, 300)
  ),

  ok = ecomet_query:unsubscribe(Client, id2),
  timer:sleep(100),

  % The object keeps the client with the subscription that is left
  #state{
    objects = Objects2
  } = sys:get_state(W),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O, Objects2)
  ),

  ecomet:edit_object(ecomet:open(O), #{
    <<"f1">> => <<"f1 value 3">>
  }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f1">> => <<"f1 value 3">>
      }
    ),
    from_client(Client, 1000)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client, 300)
  ),

  ok = ecomet_query:unsubscribe(Client, id1),
  timer:sleep(100),

  exit(Client, stop),
  timer:sleep(100),

  ok.

query_same_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_same_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12
  })),

  W1 = whereis(?WORKER(O1)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<".name">>,'=',<<"object1">>},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id2,
    [root],
    [<<"f1">>, <<"f3">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<".name">>,'=',<<"object1">>},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O1,
      #{
        <<"f1">> => <<"f1 value">>,
        <<"f2">> => <<"f2 value">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id2,
      create,
      O1,
      #{
        <<"f1">> => <<"f1 value">>,
        <<"f3">> => 12
      }
    ),
    from_client(Client2)
  ),

  W1_State1 = sys:get_state(W1),
  ?LOGDEBUG("W1_State1 ~p",[W1_State1]),

  #state{
    objects = W1_S1_Objects,
    clients = W1_S1_Clients,
    queries = W1_S1_Queries
  } = W1_State1,

  % The fields are not a part of the query, the subscriptions that have
  % the same conditions share the query even if they ask for different fields
  [Q1_ref] = maps:keys(W1_S1_Queries),

  ?assertMatch(
    #{
      Q1_ref := #query{
        conditions = {'AND',[
          {<<".folder">>,'=',F},
          {<<".name">>,'=',<<"object1">>},
          {<<"f3">>,'=',12}
        ]},
        clients = #{
          Client1 := #{
            id1 := true
          },
          Client2 := #{
            id2 := true
          }
        },
        set = _W1_S1_Q1_Set
      }
    },
    W1_S1_Queries
  ),

  % Each subscription keeps its own fields
  ?assertMatch(
    #{
      Client1 := #client{
        rights = is_admin,
        subs = #{
          id1 := #q_sub{
            fields = [<<"f1">>, <<"f2">>],
            read = _,
            no_feedback = false,
            query = Q1_ref
          }
        }
      },
      Client2 := #client{
        rights = is_admin,
        subs = #{
          id2 := #q_sub{
            fields = [<<"f1">>, <<"f3">>],
            read = _,
            no_feedback = false,
            query = Q1_ref
          }
        }
      }
    },
    W1_S1_Clients
  ),

  % The both subscriptions are attached to the object
  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id2 => true}
        }
      }
    },
    maps:get(O1, W1_S1_Objects)
  ),

  %-------------------update object--------------------
  ecomet:edit_object(ecomet:open(O1), #{ <<"f1">> => <<"f1 value 2">> }),

  % Client 1 doesn't receive the update because it's not subscribed to f4 field
  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O1,
      #{
        <<"f1">> => <<"f1 value 2">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id2,
      update,
      O1,
      #{
        <<"f1">> => <<"f1 value 2">>
      }
    ),
    from_client(Client2)
  ),

  W1_State2 = sys:get_state(W1),
  ?LOGDEBUG("W1_State2 ~p",[W1_State2]),

  #state{
    objects = W1_S2_Objects,
    clients = _W1_S2_Clients,
    queries = W1_S2_Queries
  } = W1_State2,

  ?assertEqual(
    W1_S1_Queries,
    W1_S2_Queries
  ),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id2 => true}
        }
      }
    },
    maps:get(O1, W1_S2_Objects)
  ),

  exit(Client1, stop),
  timer:sleep(100),

  W1_State3 = sys:get_state(W1),
  ?LOGDEBUG("W1_State3 ~p",[W1_State3]),

  #state{
    objects = W1_S3_Objects,
    clients = W1_S3_Clients,
    queries = W1_S3_Queries
  } = W1_State3,

  #{
    Q1_ref := #query{
      conditions = {'AND',[
        {<<".folder">>,'=',F},
        {<<".name">>,'=',<<"object1">>},
        {<<"f3">>,'=',12}
      ]},
      clients = W1_S3_Q1_Clients,
      set = _W1_S3_Q1_Set
    }
  } = W1_S3_Queries,

  % The object stays in the query, it has lost only the client that is gone
  ?assertEqual(
    #{
      O1 => #object{
        instance = ecomet_object:construct(O1),
        clients = #{
          Client2 => #o_client{
            access = true,
            subs = #{id2 => true}
          }
        }
      }
    },
    W1_S3_Objects
  ),

  ?assertEqual(
    [Client2],
    maps:keys(W1_S3_Q1_Clients)
  ),

  ?assertEqual(
    [Client2],
    maps:keys(W1_S3_Clients)
  ),


  exit(Client2, stop),
  timer:sleep(100),

  #state{
    objects = #{},
    clients = #{},
    queries = #{}
  } = sys:get_state(W1),

  ok.

% The subscriptions that have the same conditions belong to the same query whatever fields
% they ask for. It is one query in the query server and in every worker, each subscription
% gets only its own fields. The query is removed when the last of them leaves it
query_different_fields_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_different_fields_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  CreateObject =
    fun(Name)->
      ?OID(ecomet:create_object(#{
        <<".name">> => Name,
        <<".pattern">> => P1,
        <<".folder">> => F,
        <<"f1">> => <<Name/binary, " f1">>,
        <<"f2">> => <<Name/binary, " f2">>,
        <<"f3">> => 12
      }))
    end,

  O1 = CreateObject(<<"object1">>),

  QueryState0 = sys:get_state(ecomet_subscription_query),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  [ ok = ecomet_query:subscribe(
      ID,
      [root],
      Fields,
      Conditions,
      #{
        stateless => false,
        no_feedback => false,
        client => Client
      }
    ) || {Client, ID, Fields} <- [
      {Client1, id1, [<<"f1">>]},
      {Client2, id2, [<<"f2">>]}
    ]],

  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O1, #{ <<"f1">> => <<"object1 f1">> })],
    client_messages(Client1)
  ),
  ?assertEqual(
    [?SUBSCRIPTION(id2, create, O1, #{ <<"f2">> => <<"object1 f2">> })],
    client_messages(Client2)
  ),

  %-----------One query in the query server------------------------------
  Log = #{
    action => create,
    db => root,
    tags => ?NEW_SET([
      {<<".folder">>,F,simple},
      {<<"f3">>,12,simple}
    ])
  },

  [Q_ref] = ecomet_subscription_query:find(Log),

  {state, _Queries0, Key2Ref0, _Clients0} = QueryState0,
  {state, _Queries1, Key2Ref1, _Clients1} = sys:get_state(ecomet_subscription_query),

  % The fields are not in the key of the query
  ?assertEqual(
    Key2Ref0#{
      #query_id{dbs = [root], conditions = Conditions} => Q_ref
    },
    Key2Ref1
  ),

  %-----------One query in every worker----------------------------------
  [ begin
      #state{
        clients = Clients,
        queries = Queries
      } = sys:get_state(?NAME(N)),

      ?assertEqual([Q_ref], maps:keys(Queries)),

      #{
        Q_ref := #query{
          clients = QueryClients
        }
      } = Queries,

      ?assertEqual(
        #{
          Client1 => #{id1 => true},
          Client2 => #{id2 => true}
        },
        QueryClients
      ),

      % Each subscription keeps its own fields
      ?assertMatch(
        #{
          Client1 := #client{
            subs = #{
              id1 := #q_sub{
                fields = [<<"f1">>],
                query = Q_ref
              }
            }
          },
          Client2 := #client{
            subs = #{
              id2 := #q_sub{
                fields = [<<"f2">>],
                query = Q_ref
              }
            }
          }
        },
        Clients
      )

    end || N <-ecomet_subscription_pool:get_workers() ],

  %-----------Each subscription gets only its own fields-----------------
  ecomet:edit_object(ecomet:open(O1), #{ <<"f1">> => <<"object1 f1 2">> }),

  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O1, #{ <<"f1">> => <<"object1 f1 2">> })],
    client_messages(Client1)
  ),
  ?assertEqual([], client_messages(Client2)),

  ecomet:edit_object(ecomet:open(O1), #{
    <<"f1">> => <<"object1 f1 3">>,
    <<"f2">> => <<"object1 f2 3">>
  }),

  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O1, #{ <<"f1">> => <<"object1 f1 3">> })],
    client_messages(Client1)
  ),
  ?assertEqual(
    [?SUBSCRIPTION(id2, update, O1, #{ <<"f2">> => <<"object1 f2 3">> })],
    client_messages(Client2)
  ),

  O2 = CreateObject(<<"object2">>),

  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O2, #{ <<"f1">> => <<"object2 f1">> })],
    client_messages(Client1)
  ),
  ?assertEqual(
    [?SUBSCRIPTION(id2, create, O2, #{ <<"f2">> => <<"object2 f2">> })],
    client_messages(Client2)
  ),

  %-----------The first subscription leaves the query--------------------
  ok = ecomet_query:unsubscribe(Client1, id1),
  timer:sleep(100),

  % The query stays for the other subscription
  ?assertEqual([Q_ref], ecomet_subscription_query:find(Log)),

  [ begin
      #state{
        clients = Clients,
        queries = #{
          Q_ref := #query{
            clients = QueryClients
          }
        }
      } = sys:get_state(?NAME(N)),

      ?assertEqual(
        #{
          Client2 => #{id2 => true}
        },
        QueryClients
      ),
      ?assertEqual([Client2], maps:keys(Clients))

    end || N <-ecomet_subscription_pool:get_workers() ],

  ecomet:edit_object(ecomet:open(O2), #{
    <<"f1">> => <<"object2 f1 2">>,
    <<"f2">> => <<"object2 f2 2">>
  }),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual(
    [?SUBSCRIPTION(id2, update, O2, #{ <<"f2">> => <<"object2 f2 2">> })],
    client_messages(Client2)
  ),

  %-----------The last subscription leaves the query---------------------
  ok = ecomet_query:unsubscribe(Client2, id2),
  timer:sleep(100),

  % The query server has no query anymore, the workers have dropped it along with its objects
  ?assertEqual(QueryState0, sys:get_state(ecomet_subscription_query)),
  ?assertEqual([], ecomet_subscription_query:find(Log)),

  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(?NAME(N))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

% The clients join the query that already follows its objects and leave it one by one.
% The objects of the query get and lose the clients along with the query,
% an object is dropped only when it has lost its last client
query_add_remove_client_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_add_remove_client_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  [O1, O2] = [
    ?OID(ecomet:create_object(#{
      <<".name">> => Name,
      <<".pattern">> => P1,
      <<".folder">> => F,
      <<"f1">> => <<Name/binary, " f1">>,
      <<"f3">> => 12
    })) || Name <- [<<"object1">>, <<"object2">>]
  ],

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  Client3 = start_client(<<"system">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  Subscribe =
    fun(Client, ID, Stateless)->
      ecomet_query:subscribe(
        ID,
        [root],
        [<<"f1">>],
        Conditions,
        #{
          stateless => Stateless,
          no_feedback => false,
          client => Client
        }
      )
    end,

  Create =
    fun(ID, OID, Name)->
      ?SUBSCRIPTION(
        ID,
        create,
        OID,
        #{
          <<"f1">> => <<Name/binary, " f1">>
        }
      )
    end,

  % The object in the state of the worker that is in charge of it
  WorkerObject =
    fun(OID)->
      #state{
        objects = Objects
      } = sys:get_state(?WORKER(OID)),
      maps:get(OID, Objects, undefined)
    end,

  %-----------The first client starts the query--------------------------
  ok = Subscribe(Client1, id1, false),

  ?assertEqual(
    lists:sort([
      Create(id1, O1, <<"object1">>),
      Create(id1, O2, <<"object2">>)
    ]),
    client_messages(Client1)
  ),

  [Q_ref] = ecomet_subscription_query:find(
    #{
      action => create,
      db => root,
      tags => ?NEW_SET([
        {<<".folder">>,F,simple},
        {<<"f3">>,12,simple}
      ])
    }
  ),

  %-----------The client joins the query---------------------------------
  ok = Subscribe(Client2, id2, false),

  % The client gets the objects that the query already follows
  ?assertEqual(
    lists:sort([
      Create(id2, O1, <<"object1">>),
      Create(id2, O2, <<"object2">>)
    ]),
    client_messages(Client2)
  ),
  ?assertEqual([], client_messages(Client1)),

  % The client is attached to every object of the query
  [ ?assertEqual(
      #object{
        instance = ecomet_object:construct(OID),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id2 => true}
          }
        }
      },
      WorkerObject(OID)
    ) || OID <- [O1, O2] ],

  %-----------The stateless client joins the query-----------------------
  ok = Subscribe(Client3, id3, true),

  % The client doesn't get the objects but it's attached to them as well
  ?assertEqual([], client_messages(Client3)),
  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),

  [ ?assertEqual(
      #object{
        instance = ecomet_object:construct(OID),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id2 => true}
          },
          Client3 => #o_client{
            access = true,
            subs = #{id3 => true}
          }
        }
      },
      WorkerObject(OID)
    ) || OID <- [O1, O2] ],

  % Every worker keeps the clients of the query even if it has no objects for them
  [ begin
      #state{
        clients = Clients,
        queries = #{
          Q_ref := #query{
            clients = QueryClients
          }
        }
      } = sys:get_state(?NAME(N)),

      ?assertEqual(
        #{
          Client1 => #{id1 => true},
          Client2 => #{id2 => true},
          Client3 => #{id3 => true}
        },
        QueryClients
      ),
      ?assertEqual(
        lists:sort([Client1, Client2, Client3]),
        lists:sort(maps:keys(Clients))
      )

    end || N <-ecomet_subscription_pool:get_workers() ],

  % All the clients follow the objects
  ecomet:edit_object(ecomet:open(O1), #{ <<"f1">> => <<"object1 f1 2">> }),

  [ ?assertEqual(
      [?SUBSCRIPTION(ID, update, O1, #{ <<"f1">> => <<"object1 f1 2">> })],
      client_messages(Client)
    ) || {Client, ID} <- [{Client1, id1}, {Client2, id2}, {Client3, id3}] ],

  %-----------The client leaves the query--------------------------------
  ok = ecomet_query:unsubscribe(Client1, id1),
  timer:sleep(100),

  % The query keeps the other clients, the objects have lost only the client that is gone
  [ ?assertEqual(
      #object{
        instance = ecomet_object:construct(OID),
        clients = #{
          Client2 => #o_client{
            access = true,
            subs = #{id2 => true}
          },
          Client3 => #o_client{
            access = true,
            subs = #{id3 => true}
          }
        }
      },
      WorkerObject(OID)
    ) || OID <- [O1, O2] ],

  [ begin
      #state{
        clients = Clients,
        queries = #{
          Q_ref := #query{
            clients = QueryClients
          }
        }
      } = sys:get_state(?NAME(N)),

      ?assertEqual(
        #{
          Client2 => #{id2 => true},
          Client3 => #{id3 => true}
        },
        QueryClients
      ),
      ?assertEqual(
        lists:sort([Client2, Client3]),
        lists:sort(maps:keys(Clients))
      )

    end || N <-ecomet_subscription_pool:get_workers() ],

  ecomet:edit_object(ecomet:open(O2), #{ <<"f1">> => <<"object2 f1 2">> }),

  ?assertEqual([], client_messages(Client1)),
  [ ?assertEqual(
      [?SUBSCRIPTION(ID, update, O2, #{ <<"f1">> => <<"object2 f1 2">> })],
      client_messages(Client)
    ) || {Client, ID} <- [{Client2, id2}, {Client3, id3}] ],

  %-----------The last clients leave the query---------------------------
  ok = ecomet_query:unsubscribe(Client2, id2),
  timer:sleep(100),

  % The objects are kept while the query has a client
  [ ?assertEqual(
      #object{
        instance = ecomet_object:construct(OID),
        clients = #{
          Client3 => #o_client{
            access = true,
            subs = #{id3 => true}
          }
        }
      },
      WorkerObject(OID)
    ) || OID <- [O1, O2] ],

  ok = ecomet_query:unsubscribe(Client3, id3),
  timer:sleep(100),

  % The query has lost its last client, the workers drop it along with its objects
  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(?NAME(N))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  exit(Client1, stop),
  exit(Client2, stop),
  exit(Client3, stop),
  timer:sleep(100),

  ok.

% The client joins the query that already follows its objects. The worker keeps no fields
% of the objects, it reads the fields of the subscription from the storage for the create.
% The clients are admins: nothing is read for the one that is stateless or asks for no fields
query_join_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_join_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  Client3 = start_client(<<"system">>),
  Client4 = start_client(<<"system">>),
  timer:sleep(100),

  Subscribe =
    fun(Client, ID, Fields, Stateless)->
      ecomet_query:subscribe(
        ID,
        [root],
        Fields,
        {'AND',[
          {<<".folder">>,'=',F},
          {<<"f3">>,'=',12}
        ]},
        #{
          stateless => Stateless,
          no_feedback => false,
          client => Client
        }
      )
    end,

  %-----------The first client starts the query--------------------------
  ok = Subscribe(Client1, id1, [<<"f1">>], false),

  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> })],
    client_messages(Client1)
  ),

  % The object is changed while the query follows it
  ecomet:edit_object(ecomet:open(O), #{ <<"f1">> => <<"f1 value 2">> }),

  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O, #{ <<"f1">> => <<"f1 value 2">> })],
    client_messages(Client1)
  ),

  meck:new(ecomet_object, [passthrough]),

  %-----------The client joins the query---------------------------------
  ok = Subscribe(Client2, id2, [<<"f1">>, <<"f2">>], false),

  % The client gets the actual fields of the object
  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id2,
        create,
        O,
        #{
          <<"f1">> => <<"f1 value 2">>,
          <<"f2">> => <<"f2 value">>
        }
      )
    ],
    client_messages(Client2)
  ),
  ?assertEqual([], client_messages(Client1)),

  % They are read from the storage, it is one read of the fields of the subscription
  ?assertEqual(
    [{read_fields, [ecomet_object:construct(O), [<<"f1">>, <<"f2">>]]}],
    worker_reads(W)
  ),

  meck:reset(ecomet_object),

  %-----------The stateless client joins the query-----------------------
  ok = Subscribe(Client3, id3, [<<"f1">>, <<"f2">>], true),

  % The client gets no create, the worker reads nothing for it
  ?assertEqual([], client_messages(Client3)),
  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),

  ?assertEqual([], worker_reads(W)),

  %-----------The client that asks for no fields joins the query---------
  ok = Subscribe(Client4, id4, [<<".oid">>], false),

  % The create carries no fields, the worker reads nothing for it
  ?assertEqual(
    [?SUBSCRIPTION(id4, create, O, #{})],
    client_messages(Client4)
  ),
  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),
  ?assertEqual([], client_messages(Client3)),

  ?assertEqual([], worker_reads(W)),

  meck:unload(ecomet_object),

  % All the clients are attached to the object
  #state{
    objects = Objects
  } = sys:get_state(W),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id2 => true}
        },
        Client3 => #o_client{
          access = true,
          subs = #{id3 => true}
        },
        Client4 => #o_client{
          access = true,
          subs = #{id4 => true}
        }
      }
    },
    maps:get(O, Objects)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  exit(Client3, stop),
  exit(Client4, stop),
  timer:sleep(100),

  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(?NAME(N))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  ok.

query_light_update_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_light_update_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12,
    <<"f4">> => <<"f4 value">>,
    <<"f5">> => 23
  })),

  W1 = whereis(?WORKER(O1)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f5">>],
    {<<".oid">>,'=',O1},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f4">>, <<"f5">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f1">>,'=',<<"f1 value">>},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O1,
      #{
        <<"f1">> => <<"f1 value">>,
        <<"f5">> => 23
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O1,
      #{
        <<"f4">> => <<"f4 value">>,
        <<"f5">> => 23
      }
    ),
    from_client(Client2)
  ),

  W1_State1 = sys:get_state(W1),
  ?LOGDEBUG("W1_State1 ~p",[W1_State1]),

  #state{
    objects = W1_S1_Objects,
    clients = W1_S1_Clients,
    queries = W1_S1_Queries
  } = W1_State1,

  [Q1_ref] = maps:keys(W1_S1_Queries),

  % The first client is subscribed to the object itself, the second one follows it by the query
  ?assertMatch(
    #{
      Client1 := #client{
        subs = #{
          id1 := #o_sub{
            oid = O1
          }
        }
      },
      Client2 := #client{
        subs = #{
          id1 := #q_sub{
            query = Q1_ref
          }
        }
      }
    },
    W1_S1_Clients
  ),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O1, W1_S1_Objects)
  ),

  %-------------------light update (no index changes)--------------------
  ecomet:edit_object(ecomet:open(O1), #{ <<"f4">> => <<"f4 value 2">> }),

  % Client 1 doesn't receive the update because it's not subscribed to f4 field
  ?assertEqual(
    message_timeout,
    from_client(Client1)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O1,
      #{
        <<"f4">> => <<"f4 value 2">>
      }
    ),
    from_client(Client2)
  ),

  W1_State2 = sys:get_state(W1),
  ?LOGDEBUG("W1_State2 ~p",[W1_State2]),

  #state{
    objects = W1_S2_Objects,
    clients = _W1_S2_Clients,
    queries = _W1_S2_Queries
  } = W1_State2,

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O1, W1_S2_Objects)
  ),

  ecomet:edit_object(ecomet:open(O1), #{ <<"f5">> => 34 }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O1,
      #{
        <<"f5">> => 34
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O1,
      #{
        <<"f5">> => 34
      }
    ),
    from_client(Client2)
  ),

  W1_State3 = sys:get_state(W1),
  ?LOGDEBUG("W1_State3 ~p",[W1_State3]),

  #state{
    objects = W1_S3_Objects,
    clients = _W1_S3_Clients,
    queries = _W1_S3_Queries
  } = W1_State3,

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O1, W1_S3_Objects)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  #state{
    objects = #{},
    clients = #{},
    queries = #{}
  } = sys:get_state(W1),
  ok.

% The worker keeps no fields of the object. The commit that changes no field of its subscriptions
% notifies nobody. The commit that changes neither the rights of the object nor the queries
% that it is in leaves the state of the worker as it is
query_update_not_cached_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_update_not_cached_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12,
    <<"f4">> => <<"f4 value">>,
    <<"f5">> => 23
  })),

  W1 = whereis(?WORKER(O1)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>],
    {<<".oid">>,'=',O1},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f5">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),

  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O1, #{ <<"f1">> => <<"f1 value">> })],
    client_messages(Client1)
  ),
  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O1, #{ <<"f5">> => 23 })],
    client_messages(Client2)
  ),

  W1_State1 = sys:get_state(W1),
  ?LOGDEBUG("W1_State1 ~p",[W1_State1]),

  #state{
    objects = W1_S1_Objects
  } = W1_State1,

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O1, W1_S1_Objects)
  ),

  %-------------------update (index changes)-----------------------------
  ecomet:edit_object(ecomet:open(O1), #{ <<"f2">> => <<"f2 value 2">> }),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),

  ?assertEqual(W1_State1, sys:get_state(W1)),

  %-------------------light update (no index changes)--------------------
  ecomet:edit_object(ecomet:open(O1), #{ <<"f4">> => <<"f4 value 2">> }),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),

  ?assertEqual(W1_State1, sys:get_state(W1)),

  %-------------------update of the field of a subscription--------------
  ecomet:edit_object(ecomet:open(O1), #{
    <<"f1">> => <<"f1 value 2">>,
    <<"f2">> => <<"f2 value 3">>
  }),

  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O1, #{ <<"f1">> => <<"f1 value 2">> })],
    client_messages(Client1)
  ),
  ?assertEqual([], client_messages(Client2)),

  % The subscription is notified with the values of the commit, the worker has nothing to keep
  ?assertEqual(W1_State1, sys:get_state(W1)),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ?assertEqual(
    #state{
      objects = #{},
      clients = #{},
      queries = #{}
    },
    sys:get_state(W1)
  ),

  ok.

% The commit carries only the fields that have values. The create lists all the fields
% of the subscription anyway: the field that the object doesn't have is none, the field
% that is not in the pattern is undefined_field. The worker doesn't read the object for it
query_create_fields_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_create_fields_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  Client1 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>, <<"no_field">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ?assertEqual([], client_messages(Client1)),

  meck:new(ecomet_object, [passthrough]),

  %-------------------the commit creates the object----------------------
  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"object1 f1">>,
    <<"f3">> => 12
  })),

  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        create,
        O1,
        #{
          <<"f1">> => <<"object1 f1">>,
          <<"f2">> => none,
          <<"no_field">> => undefined_field
        }
      )
    ],
    client_messages(Client1)
  ),

  % The commit carries the whole object, the worker neither checks nor reads it
  ?assertEqual([], worker_reads(whereis(?WORKER(O1)))),

  %-------------------the commit updates the object----------------------
  O2 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object2">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"object2 f1">>,
    <<"f3">> => 13
  })),

  ?assertEqual([], client_messages(Client1)),

  meck:reset(ecomet_object),

  % The object enters the query, the commit doesn't change f1
  ecomet:edit_object(ecomet:open(O2), #{ <<"f3">> => 12 }),

  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        create,
        O2,
        #{
          <<"f1">> => <<"object2 f1">>,
          <<"f2">> => none,
          <<"no_field">> => undefined_field
        }
      )
    ],
    client_messages(Client1)
  ),

  % The commit carries the object as it was before, the worker takes the rest from there
  ?assertEqual([], worker_reads(whereis(?WORKER(O2)))),

  meck:unload(ecomet_object),

  % The both objects are in the query
  [ begin
      #state{
        objects = Objects
      } = sys:get_state(?WORKER(OID)),

      ?assertEqual(
        #object{
          instance = ecomet_object:construct(OID),
          clients = #{
            Client1 => #o_client{
              access = true,
              subs = #{id1 => true}
            }
          }
        },
        maps:get(OID, Objects)
      )

    end || OID <- [O1, O2] ],

  exit(Client1, stop),
  timer:sleep(100),

  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(?NAME(N))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  ok.

% The subscription to all the fields. The create lists every field of the pattern
% and the service fields whether the object has them or not. The update carries the fields
% of the commit, the field that the pattern has got after the subscription was created too
query_all_fields_test(_Config)->

  ecomet:dirty_login(<<"system">>),

  % The case adds a field to the pattern, the pattern is its own
  P = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_all_fields_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.pattern">>),
    <<".folder">> => ?OID(<<"/root/.patterns">>),
    <<"parent_pattern">> => ?OID(<<"/root/.patterns/.object">>)
  })),

  CreateField =
    fun(Name)->
      ecomet:create_object(#{
        <<".name">> => Name,
        <<".pattern">> => ?OID(<<"/root/.patterns/.field">>),
        <<".folder">> => P,
        <<"type">> => string,
        <<"index">> => none
      })
    end,

  CreateField(<<"a1">>),
  CreateField(<<"a2">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_all_fields_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    ['*'],
    {<<".folder">>,'=',F},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ?assertEqual([], client_messages(Client1)),

  %-------------------create by the commit-------------------------------
  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P,
    <<".folder">> => F,
    <<"a1">> => <<"a1 value">>
  })),

  {ok, TS} = ecomet:read_field(ecomet:open(O), <<".ts">>),

  % The object has neither a2 nor the rights, the commit doesn't carry them
  AllFields = #{
    <<".folder">> => F,
    <<".name">> => <<"object1">>,
    <<".pattern">> => P,
    <<".readgroups">> => none,
    <<".writegroups">> => none,
    <<".ts">> => TS,
    <<"a1">> => <<"a1 value">>,
    <<"a2">> => none,
    <<".oid">> => O,
    <<".path">> => <<"/root/query_all_fields_test/object1">>,
    <<".object">> => ecomet_object:construct(O)
  },

  % These are the fields of the pattern and the service fields
  ?assertEqual(
    lists:sort(maps:keys(ecomet_pattern:get_fields(P)) ++ ecomet_object:service_fields()),
    lists:sort(maps:keys(AllFields))
  ),

  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O, AllFields)],
    client_messages(Client1)
  ),

  %-------------------create at subscribe time---------------------------
  ok = ecomet_query:subscribe(
    id1,
    [root],
    ['*'],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),

  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O, AllFields)],
    client_messages(Client2)
  ),
  ?assertEqual([], client_messages(Client1)),

  %-------------------new field of the pattern---------------------------
  CreateField(<<"a3">>),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),

  % The commit changes only the new field
  ecomet:edit_object(ecomet:open(O), #{ <<"a3">> => <<"a3 value">> }),

  [ ?assertEqual(
      [?SUBSCRIPTION(id1, update, O, #{ <<"a3">> => <<"a3 value">> })],
      client_messages(Client)
    ) || Client <- [Client1, Client2] ],

  % The commit changes the new field along with the other one
  ecomet:edit_object(ecomet:open(O), #{
    <<"a1">> => <<"a1 value 2">>,
    <<"a3">> => <<"a3 value 2">>
  }),

  [ ?assertEqual(
      [
        ?SUBSCRIPTION(
          id1,
          update,
          O,
          #{
            <<"a1">> => <<"a1 value 2">>,
            <<"a3">> => <<"a3 value 2">>
          }
        )
      ],
      client_messages(Client)
    ) || Client <- [Client1, Client2] ],

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(?NAME(N))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  ok.

% The path of the object is not kept, it is computed when the create is sent.
% The subscription that is created after the object has been renamed gets its new path
query_path_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_path_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f3">> => 12
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  Client3 = start_client(<<"system">>),
  timer:sleep(100),

  Subscribe =
    fun(Client, Conditions)->
      ecomet_query:subscribe(
        id1,
        [root],
        [<<".path">>, <<"f1">>],
        Conditions,
        #{
          stateless => false,
          no_feedback => false,
          client => Client
        }
      )
    end,

  Create =
    fun(Path)->
      ?SUBSCRIPTION(
        id1,
        create,
        O,
        #{
          <<".path">> => Path,
          <<"f1">> => <<"f1 value">>
        }
      )
    end,

  % The first client is subscribed to the object itself
  ok = Subscribe(Client1, {<<".oid">>,'=',O}),

  ?assertEqual(
    [Create(<<"/root/query_path_test/object1">>)],
    client_messages(Client1)
  ),

  % The second client follows the query that the object is not in yet
  ok = Subscribe(Client2, {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',13}
  ]}),

  ?assertEqual([], client_messages(Client2)),

  %-------------------rename---------------------------------------------
  ecomet:edit_object(ecomet:open(O), #{ <<".name">> => <<"object2">> }),

  % The path is not a field of the object, the commit doesn't carry it
  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),

  %-------------------create at subscribe time---------------------------
  ok = Subscribe(Client3, {<<".oid">>,'=',O}),

  ?assertEqual(
    [Create(<<"/root/query_path_test/object2">>)],
    client_messages(Client3)
  ),
  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),

  %-------------------create by the commit-------------------------------
  ecomet:edit_object(ecomet:open(O), #{ <<"f3">> => 13 }),

  ?assertEqual(
    [Create(<<"/root/query_path_test/object2">>)],
    client_messages(Client2)
  ),
  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client3)),

  #state{
    objects = Objects
  } = sys:get_state(W),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client3 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O, Objects)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  exit(Client3, stop),
  timer:sleep(100),

  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(?NAME(N))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  ok.

% The read of a subscription fails. The worker skips the notification of this subscription,
% the other subscriptions get theirs and the commit takes its effect on the state
query_read_error_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_read_error_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  Client1 = start_client(<<"system">>),
  timer:sleep(100),

  % The field of the second subscription can't be computed
  [ ok = ecomet_query:subscribe(
      ID,
      [root],
      Fields,
      {'AND',[
        {<<".folder">>,'=',F},
        {<<"f3">>,'=',12}
      ]},
      #{
        stateless => false,
        no_feedback => false,
        client => Client1
      }
    ) || {ID, Fields} <- [
      {id1, [<<"f1">>]},
      {id2, [{<<"failed">>, {fun([_F1])-> error(read_error) end, [<<"f1">>]}}]},
      {id3, [<<"f1">>, <<"f2">>]}
    ]],

  ?assertEqual([], client_messages(Client1)),

  %-------------------create---------------------------------------------
  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12
  })),

  ?assertEqual(
    [
      ?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> }),
      ?SUBSCRIPTION(
        id3,
        create,
        O,
        #{
          <<"f1">> => <<"f1 value">>,
          <<"f2">> => <<"f2 value">>
        }
      )
    ],
    client_messages(Client1)
  ),

  % The commit is not dropped, the object is in the query with all its subscriptions
  W = whereis(?WORKER(O)),

  #state{
    objects = Objects1,
    queries = Queries1
  } = sys:get_state(W),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true, id2 => true, id3 => true}
        }
      }
    },
    maps:get(O, Objects1)
  ),

  [#query{set = Set1}] = maps:values(Queries1),
  ?assertEqual([O], set_oids(Set1)),

  %-------------------update---------------------------------------------
  ecomet:edit_object(ecomet:open(O), #{ <<"f1">> => <<"f1 value 2">> }),

  ?assertEqual(
    [
      ?SUBSCRIPTION(id1, update, O, #{ <<"f1">> => <<"f1 value 2">> }),
      ?SUBSCRIPTION(id3, update, O, #{ <<"f1">> => <<"f1 value 2">> })
    ],
    client_messages(Client1)
  ),

  exit(Client1, stop),
  timer:sleep(100),

  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(?NAME(N))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  ok.

% The deleted object leaves the sets of all the queries that it was in.
% The clients lose their subscriptions to the object itself, their subscriptions to the queries stay
query_delete_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_delete_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12,
    <<"f4">> => <<"f4 value">>
  })),

  W1 = whereis(?WORKER(O1)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  Conditions1 = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f1">>,'=',<<"f1 value">>}
  ]},
  Conditions2 = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f4">>],
    Conditions1,
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id2,
    [root],
    [<<"f2">>],
    {<<".oid">>,'=',O1},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f3">>, <<"f4">>],
    Conditions2,
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),

  ?assertEqual(
    [
      ?SUBSCRIPTION(id1, create, O1, #{ <<"f4">> => <<"f4 value">> }),
      ?SUBSCRIPTION(id2, create, O1, #{ <<"f2">> => <<"f2 value">> })
    ],
    client_messages(Client1)
  ),
  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        create,
        O1,
        #{
          <<"f3">> => 12,
          <<"f4">> => <<"f4 value">>
        }
      )
    ],
    client_messages(Client2)
  ),

  W1_State1 = sys:get_state(W1),
  ?LOGDEBUG("W1_State1 ~p",[W1_State1]),

  #state{
    objects = W1_S1_Objects,
    clients = W1_S1_Clients,
    queries = W1_S1_Queries
  } = W1_State1,

  [Q1_ref] = [
    Ref || {Ref, #query{conditions = QueryConditions}} <- maps:to_list(W1_S1_Queries),
      QueryConditions =:= Conditions1
  ],
  [Q2_ref] = [
    Ref || {Ref, #query{conditions = QueryConditions}} <- maps:to_list(W1_S1_Queries),
      QueryConditions =:= Conditions2
  ],

  #{
    Client1 := W1_S1_Client1 = #client{
      subs = #{
        id1 := W1_S1_C1_QuerySub = #q_sub{
          query = Q1_ref
        },
        id2 := #o_sub{
          oid = O1
        }
      }
    },
    Client2 := W1_S1_Client2 = #client{
      subs = #{
        id1 := #q_sub{
          query = Q2_ref
        }
      }
    }
  } = W1_S1_Clients,

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true, id2 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O1, W1_S1_Objects)
  ),

  #query{
    set = W1_S1_Q1_Set
  } = maps:get(Q1_ref, W1_S1_Queries),
  #query{
    set = W1_S1_Q2_Set
  } = maps:get(Q2_ref, W1_S1_Queries),

  ?assertEqual(true, ecomet_resultset:contains(O1, W1_S1_Q1_Set)),
  ?assertEqual(true, ecomet_resultset:contains(O1, W1_S1_Q2_Set)),

  %-----------Delete the object------------------------------------------
  ok = ecomet:delete_object(ecomet:open(O1)),

  ?assertEqual(
    [
      ?SUBSCRIPTION(id1, delete, O1, #{}),
      ?SUBSCRIPTION(id2, delete, O1, #{})
    ],
    client_messages(Client1)
  ),
  ?assertEqual(
    [
      ?SUBSCRIPTION(id1, delete, O1, #{})
    ],
    client_messages(Client2)
  ),

  W1_State2 = sys:get_state(W1),
  ?LOGDEBUG("W1_State2 ~p",[W1_State2]),

  #state{
    objects = W1_S2_Objects,
    clients = W1_S2_Clients,
    queries = W1_S2_Queries
  } = W1_State2,

  ?assertEqual(false, maps:is_key(O1, W1_S2_Objects)),

  % The queries have lost the object but not the clients
  #query{
    clients = W1_S2_Q1_Clients,
    set = W1_S2_Q1_Set
  } = maps:get(Q1_ref, W1_S2_Queries),
  #query{
    clients = W1_S2_Q2_Clients,
    set = W1_S2_Q2_Set
  } = maps:get(Q2_ref, W1_S2_Queries),

  ?assertEqual(false, ecomet_resultset:contains(O1, W1_S2_Q1_Set)),
  ?assertEqual(false, ecomet_resultset:contains(O1, W1_S2_Q2_Set)),

  ?assertEqual(
    #{
      Client1 => #{id1 => true}
    },
    W1_S2_Q1_Clients
  ),
  ?assertEqual(
    #{
      Client2 => #{id1 => true}
    },
    W1_S2_Q2_Clients
  ),

  % The subscription to the object itself has gone along with the object,
  % the subscriptions to the queries are kept as they were
  ?assertEqual(
    #{
      Client1 => W1_S1_Client1#client{
        subs = #{
          id1 => W1_S1_C1_QuerySub
        }
      },
      Client2 => W1_S1_Client2
    },
    W1_S2_Clients
  ),

  %-----------The queries go on following the objects--------------------
  O2 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object2">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12,
    <<"f4">> => <<"f4 value">>
  })),

  ?assertEqual(
    [
      ?SUBSCRIPTION(id1, create, O2, #{ <<"f4">> => <<"f4 value">> })
    ],
    client_messages(Client1)
  ),
  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        create,
        O2,
        #{
          <<"f3">> => 12,
          <<"f4">> => <<"f4 value">>
        }
      )
    ],
    client_messages(Client2)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ?assertEqual(
    #state{
      objects = #{},
      clients = #{},
      queries = #{}
    },
    sys:get_state(W1)
  ),

  ok.

query_stateless_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_stateless_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12,
    <<"f4">> => <<"f4 value">>,
    <<"f5">> => 23
  })),

  W1 = whereis(?WORKER(O1)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f4">>, <<"f5">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f1">>,'=',<<"f1 value">>},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f4">>, <<"f5">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f1">>,'=',<<"f1 value">>},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => true,
      no_feedback => false,
      client => Client2
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O1,
      #{
        <<"f4">> => <<"f4 value">>,
        <<"f5">> => 23
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2)
  ),

  W1_State1 = sys:get_state(W1),
  ?LOGDEBUG("W1_State1 ~p",[W1_State1]),

  #state{
    objects = W1_S1_Objects,
    clients = _W1_S1_Clients,
    queries = W1_S1_Queries
  } = W1_State1,

  [Q1_ref] = maps:keys(W1_S1_Queries),

  ?assertMatch(
    #query{
      conditions = _,
      clients = #{
        Client1 := _,
        Client2 := _
      },
      set = _
    },
    maps:get(Q1_ref, W1_S1_Queries)
  ),

  % The stateless subscription is attached to the object as well, it follows the updates
  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O1),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O1, W1_S1_Objects)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  #state{
    objects = #{},
    clients = #{},
    queries = #{}
  } = sys:get_state(W1),
  ok.

query_no_feedback_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_no_feedback_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12,
    <<"f4">> => <<"f4 value">>,
    <<"f5">> => 23
  })),

  W1 = whereis(?WORKER(O1)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f4">>, <<"f5">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f1">>,'=',<<"f1 value">>},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f4">>, <<"f5">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f1">>,'=',<<"f1 value">>},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => true,
      client => Client2
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O1,
      #{
        <<"f4">> => <<"f4 value">>,
        <<"f5">> => 23
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O1,
      #{
        <<"f4">> => <<"f4 value">>,
        <<"f5">> => 23
      }
    ),
    from_client(Client2)
  ),

  W1_State1 = sys:get_state(W1),
  ?LOGDEBUG("W1_State1 ~p",[W1_State1]),

  #state{
    objects = _W1_S1_Objects,
    clients = W1_S1_Clients,
    queries = W1_S1_Queries
  } = W1_State1,

  [Q1_ref] = maps:keys(W1_S1_Queries),

  ?assertMatch(
    #query{
      conditions = _,
      clients = #{
        Client1 := #{
          id1 := true
        },
        Client2 := #{
          id1 := true
        }
      },
      set = _
    },
    maps:get(Q1_ref, W1_S1_Queries)
  ),

  ?assertMatch(
    #{
      Client1 := #client{
        rights = is_admin,
        subs = #{
          id1 := #q_sub{
            read = _,
            no_feedback = false,
            query = Q1_ref
          }
        }
      },
      Client2 := #client{
        rights = is_admin,
        subs = #{
          id1 := #q_sub{
            read = _,
            no_feedback = true,
            query = Q1_ref
          }
        }
      }
    },
    W1_S1_Clients
  ),

  client_run(
    Client1,
    fun()->
      ecomet:edit_object(ecomet:open(O1), #{
        <<"f4">> => <<"f4 value 2">>
      })
    end
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O1,
      #{
        <<"f4">> => <<"f4 value 2">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O1,
      #{
        <<"f4">> => <<"f4 value 2">>
      }
    ),
    from_client(Client2)
  ),

  client_run(
    Client2,
    fun()->
      ecomet:edit_object(ecomet:open(O1), #{
        <<"f4">> => <<"f4 value 3">>
      })
    end
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O1,
      #{
        <<"f4">> => <<"f4 value 3">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

query_update_rights_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),
  U1 = ?GET(u1,Config),
  U2 = ?GET(u2,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_update_rights_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 34
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',34}
  ]},

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    Conditions,
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    Conditions,
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value">>,
        <<"f2">> => <<"f2 value">>
      }
    ),
    from_client(Client1)
  ),

  % Client2 doesn't have rights
  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  % The rights are not a part of the query conditions, the clients share the same query.
  % Each client is checked against the rights of the object
  #state{
    objects = W_S1_Objects,
    clients = W_S1_Clients,
    queries = W_S1_Queries
  } = sys:get_state(W),

  [Q_ref] = [
    Ref || {Ref, #query{conditions = QueryConditions}} <- maps:to_list(W_S1_Queries),
      QueryConditions =:= Conditions
  ],

  Rights1 = ordsets:from_list([U1, UG1]),
  Rights2 = ordsets:from_list([U2, UG2]),

  #query{
    clients = W_S1_QueryClients,
    set = W_S1_Set
  } = maps:get(Q_ref, W_S1_Queries),

  ?assertEqual(
    #{
      Client1 => #{id1 => true},
      Client2 => #{id1 => true}
    },
    W_S1_QueryClients
  ),

  % The worker keeps the rights of the clients
  ?assertMatch(
    #{
      Client1 := #client{
        rights = Rights1,
        subs = #{
          id1 := #q_sub{
            read = _,
            no_feedback = false,
            query = Q_ref
          }
        }
      },
      Client2 := #client{
        rights = Rights2,
        subs = #{
          id1 := #q_sub{
            read = _,
            no_feedback = false,
            query = Q_ref
          }
        }
      }
    },
    W_S1_Clients
  ),
  ?assertEqual(2, map_size(W_S1_Clients)),

  ?assertEqual(
    ecomet_resultset:add_oid(O, ecomet_resultset:new()),
    W_S1_Set
  ),

  % The both clients are attached to the object, the worker keeps the access of each one.
  % It keeps neither the fields nor the rights of the object
  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = false,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O, W_S1_Objects)
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<"f1">> => <<"f1 value 2">>
  }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f1">> => <<"f1 value 2">>
      }
    ),
    from_client(Client1,1000)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2,1000)
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG1, UG2]
  }),

  % Client1 has rights but the update doesn't contain the fields it subscribed
  ?assertEqual(
    message_timeout,
    from_client(Client1,1000)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value 2">>,
        <<"f2">> => <<"f2 value">>
      }
    ),
    from_client(Client2)
  ),

  % The worker keeps the actual access of the clients
  #state{
    objects = #{
      O := #object{
        clients = W_S2_ObjectClients
      }
    }
  } = sys:get_state(W),
  ?assertEqual(
    #{
      Client1 => #o_client{
        access = true,
        subs = #{id1 => true}
      },
      Client2 => #o_client{
        access = true,
        subs = #{id1 => true}
      }
    },
    W_S2_ObjectClients
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG2]
  }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      delete,
      O,
      #{}
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => none
  }),

  ?assertEqual(
    message_timeout,
    from_client(Client1, 1000)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      delete,
      O,
      #{}
    ),
    from_client(Client2, 1000)
  ),

  % Nobody has rights to read the object but it still satisfies the query.
  % The worker keeps it to notify the clients when they get the rights
  #state{
    objects = W_S3_Objects,
    queries = #{
      Q_ref := #query{
        set = W_S3_Set
      }
    }
  } = sys:get_state(W),

  ?assertEqual(
    true,
    ecomet_resultset:contains(O, W_S3_Set)
  ),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client1 => #o_client{
          access = false,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = false,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O, W_S3_Objects)
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<"f2">> => <<"f2 value 2">>
  }),

  ?assertEqual(
    message_timeout,
    from_client(Client1, 1000)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG2]
  }),

  ?assertEqual(
    message_timeout,
    from_client(Client1, 1000)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value 2">>,
        <<"f2">> => <<"f2 value 2">>
      }
    ),
    from_client(Client2)
  ),

  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG1]
  }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value 2">>,
        <<"f2">> => <<"f2 value 2">>
      }
    ),
    from_client(Client1)
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      delete,
      O,
      #{}
    ),
    from_client(Client2)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

% The rights are changed along with the subscribed fields.
% The clients that keep the access must get the update, the others must get nothing
query_update_rights_keep_access_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),

  ecomet:dirty_login(<<"system">>),

  % Neither of the clients is in this group
  UG3 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_update_rights_keep_access_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.usergroup">>),
    <<".folder">> => ?OID(<<"/root/.usergroups">>)
  })),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_update_rights_keep_access_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 34
  })),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f3">>,'=',34}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client1
    }
  ),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>, <<"f2">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f3">>,'=',34}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client2
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O,
      #{
        <<"f1">> => <<"f1 value">>,
        <<"f2">> => <<"f2 value">>
      }
    ),
    from_client(Client1)
  ),

  % Client2 doesn't have rights
  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  % Client1 keeps the access, Client2 still doesn't have it
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG1, UG3],
    <<"f1">> => <<"f1 value 2">>
  }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      update,
      O,
      #{
        <<"f1">> => <<"f1 value 2">>
      }
    ),
    from_client(Client1, 1000)
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client2, 1000)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

% The rights are not a part of the query conditions, the clients with different rights
% share the same query. A client is notified only about the objects that it has rights to read
query_rights_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),
  U1 = ?GET(u1,Config),
  U2 = ?GET(u2,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_rights_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  CreateObject =
    fun(Name, ReadGroups)->
      ?OID(ecomet:create_object(#{
        <<".name">> => Name,
        <<".pattern">> => P1,
        <<".folder">> => F,
        <<".readgroups">> => ReadGroups,
        <<"f1">> => <<Name/binary, " f1">>,
        <<"f3">> => 12,
        <<"f4">> => <<Name/binary, " f4">>
      }))
    end,

  O1 = CreateObject(<<"object1">>, [UG1]),
  O2 = CreateObject(<<"object2">>, [UG2]),
  O3 = CreateObject(<<"object3">>, [UG1, UG2]),
  % Only admins can read the object
  O4 = CreateObject(<<"object4">>, none),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  Admin = start_client(<<"system">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  Subscribe =
    fun(Client)->
      ecomet_query:subscribe(
        id1,
        [root],
        [<<"f1">>, <<"f4">>],
        Conditions,
        #{
          stateless => false,
          no_feedback => false,
          client => Client
        }
      )
    end,

  Create =
    fun(OID, Name)->
      ?SUBSCRIPTION(
        id1,
        create,
        OID,
        #{
          <<"f1">> => <<Name/binary, " f1">>,
          <<"f4">> => <<Name/binary, " f4">>
        }
      )
    end,

  %-----------The first client initializes the query---------------------
  ok = Subscribe(Client1),

  ?assertEqual(
    lists:sort([
      Create(O1, <<"object1">>),
      Create(O3, <<"object3">>)
    ]),
    client_messages(Client1)
  ),

  %-----------The other clients join the query---------------------------
  ok = Subscribe(Client2),

  ?assertEqual(
    lists:sort([
      Create(O2, <<"object2">>),
      Create(O3, <<"object3">>)
    ]),
    client_messages(Client2)
  ),

  ok = Subscribe(Admin),

  ?assertEqual(
    lists:sort([
      Create(O1, <<"object1">>),
      Create(O2, <<"object2">>),
      Create(O3, <<"object3">>),
      Create(O4, <<"object4">>)
    ]),
    client_messages(Admin)
  ),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),

  Rights1 = ordsets:from_list([U1, UG1]),
  Rights2 = ordsets:from_list([U2, UG2]),

  [ begin
      #state{
        clients = Clients,
        queries = Queries
      } = sys:get_state(?NAME(N)),

      % The clients are in the same query, each one has its own rights
      [QueryClients] = [
        QClients || #query{conditions = QueryConditions, clients = QClients} <- maps:values(Queries),
          QueryConditions =:= Conditions
      ],

      ?assertEqual(
        #{
          Client1 => #{id1 => true},
          Client2 => #{id1 => true},
          Admin => #{id1 => true}
        },
        QueryClients
      ),

      ?assertMatch(
        #{
          Client1 := #client{
            rights = Rights1
          },
          Client2 := #client{
            rights = Rights2
          },
          Admin := #client{
            rights = is_admin
          }
        },
        Clients
      ),
      ?assertEqual(3, map_size(Clients))

    end || N <-ecomet_subscription_pool:get_workers() ],

  %-----------New object-------------------------------------------------
  O5 = CreateObject(<<"object5">>, [UG2]),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([Create(O5, <<"object5">>)], client_messages(Client2)),
  ?assertEqual([Create(O5, <<"object5">>)], client_messages(Admin)),

  %-----------Update-----------------------------------------------------
  ecomet:edit_object(ecomet:open(O1), #{ <<"f1">> => <<"object1 f1 2">> }),

  UpdateO1 = ?SUBSCRIPTION(id1, update, O1, #{ <<"f1">> => <<"object1 f1 2">> }),
  ?assertEqual([UpdateO1], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),
  ?assertEqual([UpdateO1], client_messages(Admin)),

  %-----------Light update (no index changes)----------------------------
  ecomet:edit_object(ecomet:open(O2), #{ <<"f4">> => <<"object2 f4 2">> }),

  UpdateO2 = ?SUBSCRIPTION(id1, update, O2, #{ <<"f4">> => <<"object2 f4 2">> }),
  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([UpdateO2], client_messages(Client2)),
  ?assertEqual([UpdateO2], client_messages(Admin)),

  %-----------The object without read groups-----------------------------
  ecomet:edit_object(ecomet:open(O4), #{ <<"f1">> => <<"object4 f1 2">> }),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),
  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O4, #{ <<"f1">> => <<"object4 f1 2">> })],
    client_messages(Admin)
  ),

  %-----------The object doesn't meet the conditions any more------------
  ecomet:edit_object(ecomet:open(O1), #{ <<"f3">> => 13 }),

  DeleteO1 = ?SUBSCRIPTION(id1, delete, O1, #{}),
  ?assertEqual([DeleteO1], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),
  ?assertEqual([DeleteO1], client_messages(Admin)),

  %-----------The object meets the conditions again----------------------
  ecomet:edit_object(ecomet:open(O1), #{ <<"f3">> => 12 }),

  CreateO1 = ?SUBSCRIPTION(
    id1,
    create,
    O1,
    #{
      <<"f1">> => <<"object1 f1 2">>,
      <<"f4">> => <<"object1 f4">>
    }
  ),
  ?assertEqual([CreateO1], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),
  ?assertEqual([CreateO1], client_messages(Admin)),

  %-----------Delete objects---------------------------------------------
  ok = ecomet:delete_object(ecomet:open(O2)),

  DeleteO2 = ?SUBSCRIPTION(id1, delete, O2, #{}),
  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([DeleteO2], client_messages(Client2)),
  ?assertEqual([DeleteO2], client_messages(Admin)),

  ok = ecomet:delete_object(ecomet:open(O3)),

  DeleteO3 = ?SUBSCRIPTION(id1, delete, O3, #{}),
  ?assertEqual([DeleteO3], client_messages(Client1)),
  ?assertEqual([DeleteO3], client_messages(Client2)),
  ?assertEqual([DeleteO3], client_messages(Admin)),

  ok = ecomet:delete_object(ecomet:open(O4)),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),
  ?assertEqual([?SUBSCRIPTION(id1, delete, O4, #{})], client_messages(Admin)),

  exit(Client1, stop),
  exit(Client2, stop),
  exit(Admin, stop),
  timer:sleep(100),

  ok.

% The client joins the query when the read groups of one of its objects can't be read.
% The client is attached to the object without the access to it,
% the other objects of the query are not affected
query_rights_read_error_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_rights_read_error_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  CreateObject =
    fun(Name)->
      ?OID(ecomet:create_object(#{
        <<".name">> => Name,
        <<".pattern">> => P1,
        <<".folder">> => F,
        <<".readgroups">> => [UG1],
        <<"f1">> => <<Name/binary, " f1">>,
        <<"f3">> => 12
      }))
    end,

  O1 = CreateObject(<<"object1">>),
  % The read groups of the object are not going to be available
  O2 = CreateObject(<<"object2">>),
  O3 = CreateObject(<<"object3">>),

  Client1 = start_client(<<"user1">>),
  Admin = start_client(<<"system">>),
  timer:sleep(100),

  Subscribe =
    fun(Client)->
      ecomet_query:subscribe(
        id1,
        [root],
        [<<"f1">>],
        {'AND',[
          {<<".folder">>,'=',F},
          {<<"f3">>,'=',12}
        ]},
        #{
          stateless => false,
          no_feedback => false,
          client => Client
        }
      )
    end,

  Create =
    fun(OID, Name)->
      ?SUBSCRIPTION(
        id1,
        create,
        OID,
        #{
          <<"f1">> => <<Name/binary, " f1">>
        }
      )
    end,

  %-----------The admin initializes the query----------------------------
  ok = Subscribe(Admin),

  ?assertEqual(
    lists:sort([
      Create(O1, <<"object1">>),
      Create(O2, <<"object2">>),
      Create(O3, <<"object3">>)
    ]),
    client_messages(Admin)
  ),

  %-----------The client joins the query---------------------------------
  meck:new(ecomet, [passthrough]),
  meck:expect(ecomet, read_field, fun(Object, Field)->
    case {ecomet_object:get_oid(Object), Field} of
      {O2, <<".readgroups">>}->
        {error, not_available};
      _->
        meck:passthrough([Object, Field])
    end
  end),

  ok = Subscribe(Client1),

  % The client has rights for all the objects but it gets only those
  % that the worker was able to check the rights for
  ?assertEqual(
    lists:sort([
      Create(O1, <<"object1">>),
      Create(O3, <<"object3">>)
    ]),
    client_messages(Client1)
  ),
  ?assertEqual([], client_messages(Admin)),

  meck:unload(ecomet),

  % The client is attached to all the objects of the query
  [ begin
      #state{
        objects = Objects
      } = sys:get_state(?WORKER(OID)),

      ?assertEqual(
        #object{
          instance = ecomet_object:construct(OID),
          clients = #{
            Client1 => #o_client{
              access = Access,
              subs = #{id1 => true}
            },
            Admin => #o_client{
              access = true,
              subs = #{id1 => true}
            }
          }
        },
        maps:get(OID, Objects)
      )

    end || {OID, Access} <- [
      {O1, true},
      {O2, false},
      {O3, true}
    ]],

  %-----------Update-----------------------------------------------------
  ecomet:edit_object(ecomet:open(O2), #{ <<"f1">> => <<"object2 f1 2">> }),

  % The client is not notified about the object that it has no access to
  ?assertEqual([], client_messages(Client1)),
  ?assertEqual(
    [?SUBSCRIPTION(id1, update, O2, #{ <<"f1">> => <<"object2 f1 2">> })],
    client_messages(Admin)
  ),

  ecomet:edit_object(ecomet:open(O3), #{ <<"f1">> => <<"object3 f1 2">> }),

  UpdateO3 = ?SUBSCRIPTION(id1, update, O3, #{ <<"f1">> => <<"object3 f1 2">> }),
  ?assertEqual([UpdateO3], client_messages(Client1)),
  ?assertEqual([UpdateO3], client_messages(Admin)),

  exit(Client1, stop),
  exit(Admin, stop),
  timer:sleep(100),

  ok.

% The rights of the object and its membership in the query are changed by the same commit
query_update_rights_membership_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_update_rights_membership_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"f1 value">>,
    <<"f3">> => 12
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  [ ok = ecomet_query:subscribe(
      id1,
      [root],
      [<<"f1">>],
      Conditions,
      #{
        stateless => false,
        no_feedback => false,
        client => Client
      }
    ) || Client <- [Client1, Client2] ],

  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> })],
    client_messages(Client1)
  ),
  ?assertEqual([], client_messages(Client2)),

  #state{
    queries = Queries1
  } = sys:get_state(W),

  [Q_ref] = [
    Ref || {Ref, #query{conditions = QueryConditions}} <- maps:to_list(Queries1),
      QueryConditions =:= Conditions
  ],

  %-----------The object leaves the query--------------------------------
  % Client2 gets the rights but the object is not in the query already
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG2],
    <<"f3">> => 13
  }),

  ?assertEqual(
    [?SUBSCRIPTION(id1, delete, O, #{})],
    client_messages(Client1)
  ),
  ?assertEqual([], client_messages(Client2)),

  #state{
    objects = Objects2,
    queries = #{
      Q_ref := #query{
        set = Set2
      }
    }
  } = sys:get_state(W),

  ?assertEqual(false, maps:is_key(O, Objects2)),
  ?assertEqual(false, ecomet_resultset:contains(O, Set2)),

  %-----------The object comes back to the query-------------------------
  % Client2 loses the rights, it must not see the object
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"f1 value 2">>,
    <<"f3">> => 12
  }),

  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value 2">> })],
    client_messages(Client1)
  ),
  ?assertEqual([], client_messages(Client2)),

  #state{
    objects = Objects3,
    queries = #{
      Q_ref := #query{
        set = Set3
      }
    }
  } = sys:get_state(W),

  ?assertEqual(true, ecomet_resultset:contains(O, Set3)),

  % The clients are attached to the object again, their access is checked
  % against the rights that the object has got by the commit
  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client1 => #o_client{
          access = true,
          subs = #{id1 => true}
        },
        Client2 => #o_client{
          access = false,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O, Objects3)
  ),

  %-----------The object stays in the query------------------------------
  % The rights are changed along with the subscribed field
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG2],
    <<"f1">> => <<"f1 value 3">>
  }),

  ?assertEqual(
    [?SUBSCRIPTION(id1, delete, O, #{})],
    client_messages(Client1)
  ),
  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value 3">> })],
    client_messages(Client2)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

% The object is in several queries, the clients have several subscriptions.
% When the rights of the object are changed every subscription is notified
query_update_rights_multi_subscriptions_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_update_rights_multi_subscriptions_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  timer:sleep(100),

  Conditions1 = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},
  Conditions2 = {'AND',[
    {<<".folder">>,'=',F},
    {<<".name">>,'=',<<"object1">>}
  ]},

  [ ok = ecomet_query:subscribe(
      ID,
      [root],
      Fields,
      Conditions,
      #{
        stateless => false,
        no_feedback => false,
        client => Client
      }
    ) || {Client, ID, Fields, Conditions} <- [
      % Client1 has subscriptions to the different queries
      {Client1, id1, [<<"f1">>], Conditions1},
      {Client1, id2, [<<"f2">>], Conditions2},
      % Client2 has two subscriptions to the same query
      {Client2, id1, [<<"f1">>], Conditions1},
      {Client2, id2, [<<"f1">>], Conditions1}
    ]],

  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> }),
      ?SUBSCRIPTION(id2, create, O, #{ <<"f2">> => <<"f2 value">> })
    ]),
    client_messages(Client1)
  ),
  ?assertEqual([], client_messages(Client2)),

  #state{
    objects = #{
      O := #object{
        clients = ObjectClients
      }
    },
    clients = Clients
  } = sys:get_state(W),

  % The subscriptions of the both queries are attached to the object
  ?assertEqual(
    #{
      Client1 => #o_client{
        access = true,
        subs = #{id1 => true, id2 => true}
      },
      Client2 => #o_client{
        access = false,
        subs = #{id1 => true, id2 => true}
      }
    },
    ObjectClients
  ),
  % Each subscription keeps its own fields
  ?assertMatch(
    #{
      Client1 := #client{
        subs = #{
          id1 := #q_sub{
            fields = [<<"f1">>]
          },
          id2 := #q_sub{
            fields = [<<"f2">>]
          }
        }
      },
      Client2 := #client{
        subs = #{
          id1 := #q_sub{
            fields = [<<"f1">>]
          },
          id2 := #q_sub{
            fields = [<<"f1">>]
          }
        }
      }
    },
    Clients
  ),

  %-----------Client1 loses the rights, Client2 gets them----------------
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG2]
  }),

  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, delete, O, #{}),
      ?SUBSCRIPTION(id2, delete, O, #{})
    ]),
    client_messages(Client1)
  ),
  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> }),
      ?SUBSCRIPTION(id2, create, O, #{ <<"f1">> => <<"f1 value">> })
    ]),
    client_messages(Client2)
  ),

  %-----------Client1 gets the rights back, Client2 keeps them-----------
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG1, UG2],
    <<"f2">> => <<"f2 value 2">>
  }),

  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> }),
      ?SUBSCRIPTION(id2, create, O, #{ <<"f2">> => <<"f2 value 2">> })
    ]),
    client_messages(Client1)
  ),
  % Client2 is not subscribed to the changed field
  ?assertEqual([], client_messages(Client2)),

  %-----------Client1 keeps the rights, Client2 loses them---------------
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG1],
    <<"f2">> => <<"f2 value 3">>
  }),

  % Only the subscription to the changed field gets the update
  ?assertEqual(
    [?SUBSCRIPTION(id2, update, O, #{ <<"f2">> => <<"f2 value 3">> })],
    client_messages(Client1)
  ),
  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, delete, O, #{}),
      ?SUBSCRIPTION(id2, delete, O, #{})
    ]),
    client_messages(Client2)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

% The client follows the same object by the subscription to the object itself and by the query.
% When the rights of the object are changed the both subscriptions of the client are notified
query_update_rights_object_subscription_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_update_rights_object_subscription_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  timer:sleep(100),

  ObjectConditions = {<<".oid">>,'=',O},
  QueryConditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  [ ok = ecomet_query:subscribe(
      ID,
      [root],
      Fields,
      Conditions,
      #{
        stateless => false,
        no_feedback => false,
        client => Client
      }
    ) || {Client, ID, Fields, Conditions} <- [
      % Each client has the subscription to the object and the subscription to the query
      {Client1, id1, [<<"f1">>], ObjectConditions},
      {Client1, id2, [<<"f2">>], QueryConditions},
      {Client2, id1, [<<"f1">>], ObjectConditions},
      {Client2, id2, [<<"f2">>], QueryConditions}
    ]],

  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> }),
      ?SUBSCRIPTION(id2, create, O, #{ <<"f2">> => <<"f2 value">> })
    ]),
    client_messages(Client1)
  ),
  ?assertEqual([], client_messages(Client2)),

  W_State1 = sys:get_state(W),
  ?LOGDEBUG("W_State1 ~p",[W_State1]),

  #state{
    objects = W_S1_Objects
  } = W_State1,

  % The both subscriptions of the client are attached to the object, they share its access
  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true, id2 => true}
          },
          Client2 => #o_client{
            access = false,
            subs = #{id1 => true, id2 => true}
          }
        }
      }
    },
    W_S1_Objects
  ),

  %-----------Client1 loses the rights, Client2 gets them----------------
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG2]
  }),

  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, delete, O, #{}),
      ?SUBSCRIPTION(id2, delete, O, #{})
    ]),
    client_messages(Client1)
  ),
  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> }),
      ?SUBSCRIPTION(id2, create, O, #{ <<"f2">> => <<"f2 value">> })
    ]),
    client_messages(Client2)
  ),

  W_State2 = sys:get_state(W),
  ?LOGDEBUG("W_State2 ~p",[W_State2]),

  #state{
    objects = W_S2_Objects
  } = W_State2,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = false,
            subs = #{id1 => true, id2 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id1 => true, id2 => true}
          }
        }
      }
    },
    W_S2_Objects
  ),

  %-----------Client1 gets the rights back, Client2 loses them-----------
  ecomet:edit_object(ecomet:open(O),#{
    <<".readgroups">> => [UG1]
  }),

  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> }),
      ?SUBSCRIPTION(id2, create, O, #{ <<"f2">> => <<"f2 value">> })
    ]),
    client_messages(Client1)
  ),
  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, delete, O, #{}),
      ?SUBSCRIPTION(id2, delete, O, #{})
    ]),
    client_messages(Client2)
  ),

  W_State3 = sys:get_state(W),
  ?LOGDEBUG("W_State3 ~p",[W_State3]),

  #state{
    objects = W_S3_Objects
  } = W_State3,

  % The clients have the same access as they had at the beginning
  ?assertEqual(W_S1_Objects, W_S3_Objects),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

% The workers don't remove the subscriptions to the queries by themselves.
% When the client unsubscribes or dies the workers remove its subscriptions to the objects,
% its subscriptions to the queries stay until the query server removes them
query_lifecycle_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_lifecycle_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12
  })),

  W = whereis(?WORKER(O)),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  QueryConditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},
  ObjectConditions = {<<".oid">>,'=',O},

  [ ok = ecomet_query:subscribe(
      ID,
      [root],
      Fields,
      Conditions,
      #{
        stateless => false,
        no_feedback => false,
        client => Client
      }
    ) || {Client, ID, Fields, Conditions} <- [
      % Each client has the subscription to the query and the subscription to the object
      {Client1, id1, [<<"f1">>], QueryConditions},
      {Client1, id2, [<<"f2">>], ObjectConditions},
      {Client2, id1, [<<"f1">>], QueryConditions},
      {Client2, id2, [<<"f2">>], ObjectConditions}
    ]],

  [ ?assertEqual(
      lists:sort([
        ?SUBSCRIPTION(id1, create, O, #{ <<"f1">> => <<"f1 value">> }),
        ?SUBSCRIPTION(id2, create, O, #{ <<"f2">> => <<"f2 value">> })
      ]),
      client_messages(Client)
    ) || Client <- [Client1, Client2] ],

  W_State1 = sys:get_state(W),
  ?LOGDEBUG("W_State1 ~p",[W_State1]),

  #state{
    objects = W_S1_Objects,
    clients = W_S1_Clients,
    queries = W_S1_Queries
  } = W_State1,

  [Q_ref] = maps:keys(W_S1_Queries),

  #{
    Client1 := W_S1_Client1 = #client{
      subs = #{
        id1 := W_S1_C1_QuerySub = #q_sub{
          query = Q_ref
        },
        id2 := #o_sub{
          oid = O
        }
      }
    },
    Client2 := W_S1_Client2 = #client{
      subs = #{
        id1 := W_S1_C2_QuerySub = #q_sub{
          query = Q_ref
        },
        id2 := #o_sub{
          oid = O
        }
      }
    }
  } = W_S1_Clients,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true, id2 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id1 => true, id2 => true}
          }
        }
      }
    },
    W_S1_Objects
  ),

  %-----------The client unsubscribes, the query server is late----------
  ok = sys:suspend(ecomet_subscription_query),

  ok = ecomet_query:unsubscribe(Client1, id1),
  ok = ecomet_query:unsubscribe(Client1, id2),

  W_State2 = sys:get_state(W),
  ?LOGDEBUG("W_State2 ~p",[W_State2]),

  #state{
    objects = W_S2_Objects,
    clients = W_S2_Clients,
    queries = W_S2_Queries
  } = W_State2,

  % The object has lost only the subscription to the object itself
  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          },
          Client2 => #o_client{
            access = true,
            subs = #{id1 => true, id2 => true}
          }
        }
      }
    },
    W_S2_Objects
  ),

  % The client keeps the subscription to the query
  ?assertEqual(
    #{
      Client1 => W_S1_Client1#client{
        subs = #{
          id1 => W_S1_C1_QuerySub
        }
      },
      Client2 => W_S1_Client2
    },
    W_S2_Clients
  ),

  ?assertEqual(W_S1_Queries, W_S2_Queries),

  % The client is still in the query in all the workers
  [ begin
      #state{
        clients = Clients,
        queries = #{
          Q_ref := #query{
            clients = QueryClients
          }
        }
      } = sys:get_state(?NAME(N)),

      ?assertEqual(
        #{
          Client1 => #{id1 => true},
          Client2 => #{id1 => true}
        },
        QueryClients
      ),
      ?assertMatch(
        #{
          Client1 := #client{
            subs = #{
              id1 := #q_sub{
                query = Q_ref
              }
            }
          }
        },
        Clients
      )

    end || N <-ecomet_subscription_pool:get_workers() ],

  %-----------The query server removes the subscription------------------
  ok = sys:resume(ecomet_subscription_query),
  timer:sleep(100),

  W_State3 = sys:get_state(W),
  ?LOGDEBUG("W_State3 ~p",[W_State3]),

  #state{
    objects = W_S3_Objects,
    clients = W_S3_Clients,
    queries = W_S3_Queries
  } = W_State3,

  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client2 => #o_client{
            access = true,
            subs = #{id1 => true, id2 => true}
          }
        }
      }
    },
    W_S3_Objects
  ),

  ?assertEqual(
    #{
      Client2 => W_S1_Client2
    },
    W_S3_Clients
  ),

  [ begin
      #state{
        clients = Clients,
        queries = #{
          Q_ref := #query{
            clients = QueryClients
          }
        }
      } = sys:get_state(?NAME(N)),

      ?assertEqual(
        #{
          Client2 => #{id1 => true}
        },
        QueryClients
      ),
      ?assertEqual([Client2], maps:keys(Clients))

    end || N <-ecomet_subscription_pool:get_workers() ],

  %-----------The client dies, the query server is late------------------
  ok = sys:suspend(ecomet_subscription_query),

  exit(Client2, stop),
  timer:sleep(100),

  W_State4 = sys:get_state(W),
  ?LOGDEBUG("W_State4 ~p",[W_State4]),

  #state{
    objects = W_S4_Objects,
    clients = W_S4_Clients,
    queries = W_S4_Queries
  } = W_State4,

  % The client that has the both kinds of subscriptions loses only the subscription to the object
  ?assertEqual(
    #{
      O => #object{
        instance = ecomet_object:construct(O),
        clients = #{
          Client2 => #o_client{
            access = true,
            subs = #{id1 => true}
          }
        }
      }
    },
    W_S4_Objects
  ),

  ?assertEqual(
    #{
      Client2 => W_S1_Client2#client{
        subs = #{
          id1 => W_S1_C2_QuerySub
        }
      }
    },
    W_S4_Clients
  ),

  ?assertEqual(W_S3_Queries, W_S4_Queries),

  % The client is still in the query in all the workers
  [ begin
      #state{
        clients = Clients,
        queries = #{
          Q_ref := #query{
            clients = QueryClients
          }
        }
      } = sys:get_state(?NAME(N)),

      ?assertEqual(
        #{
          Client2 => #{id1 => true}
        },
        QueryClients
      ),
      ?assertMatch(
        #{
          Client2 := #client{
            subs = #{
              id1 := #q_sub{
                query = Q_ref
              }
            }
          }
        },
        Clients
      ),
      ?assertEqual(1, map_size(Clients))

    end || N <-ecomet_subscription_pool:get_workers() ],

  %-----------The query server removes the client------------------------
  ok = sys:resume(ecomet_subscription_query),
  timer:sleep(100),

  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(?NAME(N))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  exit(Client1, stop),
  timer:sleep(100),

  ok.

% The client of the query dies. The query stays in the index until the query server
% removes the client, the commits go on finding it. The workers keep the query until then,
% so no object is left waiting for the query that is already gone
query_client_down_wait_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_client_down_wait_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  CreateObject =
    fun(Name)->
      ?OID(ecomet:create_object(#{
        <<".name">> => Name,
        <<".pattern">> => P1,
        <<".folder">> => F,
        <<"f1">> => <<Name/binary, " f1">>,
        <<"f3">> => 12
      }))
    end,

  O1 = CreateObject(<<"object1">>),

  QueryState0 = sys:get_state(ecomet_subscription_query),

  Client = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<"f1">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client
    }
  ),

  ?assertEqual(
    [?SUBSCRIPTION(id1, create, O1, #{ <<"f1">> => <<"object1 f1">> })],
    client_messages(Client)
  ),

  Log = #{
    action => create,
    db => root,
    tags => ?NEW_SET([
      {<<".folder">>,F,simple},
      {<<"f3">>,12,simple}
    ])
  },

  [Q_ref] = ecomet_subscription_query:find(Log),

  %-----------The client dies, the query server is late------------------
  ok = sys:suspend(ecomet_subscription_query),

  exit(Client, stop),
  timer:sleep(100),

  % The query is still in the index
  ?assertEqual([Q_ref], ecomet_subscription_query:find(Log)),

  % The workers keep the query and its client
  [ begin
      #state{
        clients = Clients,
        queries = #{
          Q_ref := #query{
            clients = QueryClients
          }
        }
      } = sys:get_state(?NAME(N)),

      ?assertEqual(
        #{
          Client => #{id1 => true}
        },
        QueryClients
      ),
      ?assertEqual([Client], maps:keys(Clients))

    end || N <-ecomet_subscription_pool:get_workers() ],

  %-----------New object-------------------------------------------------
  O2 = CreateObject(<<"object2">>),

  W2 = whereis(?WORKER(O2)),

  W2_State1 = sys:get_state(W2),
  ?LOGDEBUG("W2_State1 ~p",[W2_State1]),

  #state{
    objects = W2_S1_Objects,
    queries = W2_S1_Queries
  } = W2_State1,

  % The worker knows the query that the commit has found, the object is added to it
  #query{
    clients = W2_S1_QueryClients,
    set = W2_S1_Set
  } = maps:get(Q_ref, W2_S1_Queries),

  ?assertEqual(
    #{
      Client => #{id1 => true}
    },
    W2_S1_QueryClients
  ),
  ?assertEqual(true, ecomet_resultset:contains(O2, W2_S1_Set)),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O2),
      clients = #{
        Client => #o_client{
          access = true,
          subs = #{id1 => true}
        }
      }
    },
    maps:get(O2, W2_S1_Objects)
  ),

  %-----------The query server removes the client------------------------
  ok = sys:resume(ecomet_subscription_query),
  timer:sleep(100),

  ?assertEqual(QueryState0, sys:get_state(ecomet_subscription_query)),
  ?assertEqual([], ecomet_subscription_query:find(Log)),

  % The workers have dropped the query along with its objects, nothing waits for it
  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(?NAME(N))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  ok.

% The admin follows a lot of objects by the query and asks for no fields of them.
% Such an object is its instance and the clients. All the objects of a worker share
% the same term for the client and, as they have no other clients, the same map of the clients
query_memory_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_memory_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  OIDs = lists:sort([
    ?OID(ecomet:create_object(#{
      <<".name">> => <<"object", (integer_to_binary(I))/binary>>,
      <<".pattern">> => P1,
      <<".folder">> => F,
      <<"f3">> => 12
    })) || I <- lists:seq(1, 200)
  ]),

  Workers = [?NAME(N) || N <-ecomet_subscription_pool:get_workers()],

  Client = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id1,
    [root],
    [<<".oid">>],
    {'AND',[
      {<<".folder">>,'=',F},
      {<<"f3">>,'=',12}
    ]},
    #{
      stateless => false,
      no_feedback => false,
      client => Client
    }
  ),

  ?assertEqual(
    lists:sort([?SUBSCRIPTION(id1, create, OID, #{}) || OID <- OIDs]),
    client_messages(Client)
  ),

  ObjectClient = #o_client{
    access = true,
    subs = #{id1 => true}
  },
  ObjectClients = #{
    Client => ObjectClient
  },

  Sizes =
    fun(Term)->
      {erts_debug:size(Term), erts_debug:flat_size(Term)}
    end,

  Self = self(),

  [ begin
      WorkerOIDs = [OID || OID <- OIDs, ?WORKER(OID) =:= W],

      #state{
        objects = Objects
      } = sys:get_state(W),

      % The object is its instance and the clients
      ?assertEqual(
        maps:from_list([
          {OID, #object{
            instance = ecomet_object:construct(OID),
            clients = ObjectClients
          }} || OID <- WorkerOIDs
        ]),
        Objects
      ),

      % The sizes are taken inside the worker, a copy of its state doesn't keep the terms shared
      sys:replace_state(W, fun(State = #state{objects = WorkerObjects})->
        ClientsMaps = [Clients || #object{clients = Clients} <- maps:values(WorkerObjects)],
        ClientTerms = [maps:get(Client, Clients) || Clients <- ClientsMaps],
        Self ! {W, Sizes(ClientTerms), Sizes(ClientsMaps)},
        State
      end),

      % All the objects refer to the same term of the client and to the same map of the clients.
      % Together they take as much as the list where one term is repeated for every object
      Count = length(WorkerOIDs),

      receive
        {W, ClientTermsSizes, ClientsMapsSizes}->
          ?assertEqual(
            Sizes(lists:duplicate(Count, ObjectClient)),
            ClientTermsSizes
          ),
          ?assertEqual(
            Sizes(lists:duplicate(Count, ObjectClients)),
            ClientsMapsSizes
          )
      end

    end || W <- Workers ],

  exit(Client, stop),
  timer:sleep(100),

  ok.

% The initial set of the query is taken from the index. An object from the set can be
% already deleted when the worker initializes the query, it must be dropped from the query
% The initial set of a query is split by the workers that are in charge of the objects
query_group_by_workers_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_group_by_workers_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  OIDs = lists:sort([
    ?OID(ecomet:create_object(#{
      <<".name">> => <<"object", (integer_to_binary(I))/binary>>,
      <<".pattern">> => P1,
      <<".folder">> => F
    })) || I <- lists:seq(1, 30)
  ]),

  Workers = [?NAME(N) || N <-ecomet_subscription_pool:get_workers()],

  % Every worker has its set even if it is in charge of no objects
  ?assertEqual(
    maps:from_list([{W, ecomet_resultset:new()} || W <- Workers]),
    ecomet_subscription_object:group_by_workers(ecomet_resultset:new())
  ),

  InitSet = lists:foldl(
    fun ecomet_resultset:add_oid/2,
    ecomet_resultset:new(),
    OIDs
  ),

  ByWorkers = ecomet_subscription_object:group_by_workers(InitSet),

  ?assertEqual(
    lists:sort(Workers),
    lists:sort(maps:keys(ByWorkers))
  ),

  [ ?assertEqual(
      [OID || OID <- OIDs, ?WORKER(OID) =:= W],
      set_oids(maps:get(W, ByWorkers))
    ) || W <- Workers ],

  ok.

query_init_not_exists_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_init_not_exists_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  [O1, Deleted] = [
    ?OID(ecomet:create_object(#{
      <<".name">> => Name,
      <<".pattern">> => P1,
      <<".folder">> => F,
      <<"f1">> => <<"f1 value">>,
      <<"f2">> => <<"f2 value">>,
      <<"f3">> => 12
    })) || Name <- [<<"object1">>, <<"object2">>]
  ],

  ok = ecomet:delete_object(ecomet:open(Deleted)),

  Client = start_client(<<"system">>),
  timer:sleep(100),

  Deps = [<<"f1">>,<<"f2">>],
  Read =
    fun(Changes, Fields)->
      maps:with(Changes -- (Changes -- Deps),Fields)
    end,

  Q_ref = make_ref(),

  InitSet = lists:foldl(
    fun ecomet_resultset:add_oid/2,
    ecomet_resultset:new(),
    [O1, Deleted]
  ),

  ok = ecomet_subscription_object:init_query(
    Q_ref,
    #subscribe{
      id = id1,
      client = Client,
      rights = is_admin,
      dbs = [root],
      read = Read,
      deps = Deps,
      conditions = {'AND',[
        {<<".folder">>,'=',F},
        {<<"f3">>,'=',12}
      ]},
      params = #{
        stateless => false,
        no_feedback => false
      }
    },
    ecomet_subscription_object:group_by_workers(InitSet)
  ),

  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id1,
        create,
        O1,
        #{
          <<"f1">> => <<"f1 value">>,
          <<"f2">> => <<"f2 value">>
        }
      )
    ],
    client_messages(Client)
  ),

  % Every worker has initialized the query, the deleted object is not in it
  [ begin
      #state{
        objects = Objects,
        clients = Clients,
        queries = #{
          Q_ref := #query{
            clients = QueryClients,
            set = Set
          }
        }
      } = sys:get_state(?NAME(N)),

      ?assertEqual(
        #{
          Client => #{id1 => true}
        },
        QueryClients
      ),

      ?assertMatch(
        #{
          Client := #client{
            rights = is_admin,
            subs = #{
              id1 := #q_sub{
                query = Q_ref
              }
            }
          }
        },
        Clients
      ),

      ?assertEqual(false, maps:is_key(Deleted, Objects)),
      ?assertEqual(false, ecomet_resultset:contains(Deleted, Set))

    end || N <-ecomet_subscription_pool:get_workers() ],

  #state{
    objects = #{
      O1 := #object{
        clients = O1_Clients
      }
    },
    queries = #{
      Q_ref := #query{
        set = O1_Set
      }
    }
  } = sys:get_state(whereis(?WORKER(O1))),

  ?assertEqual(
    #{
      Client => #o_client{
        access = true,
        subs = #{id1 => true}
      }
    },
    O1_Clients
  ),
  ?assertEqual(
    ecomet_resultset:add_oid(O1, ecomet_resultset:new()),
    O1_Set
  ),

  % The query is not registered in the query server, remove it from the workers
  ok = ecomet_subscription_object:remove_query_client(Q_ref, Client, id1),

  [ begin
      #state{
        objects = Objects,
        clients = Clients,
        queries = Queries
      } = sys:get_state(?NAME(N)),

      ?assertEqual(false, maps:is_key(Q_ref, Queries)),
      ?assertEqual(false, maps:is_key(O1, Objects)),
      ?assertEqual(false, maps:is_key(Client, Clients))

    end || N <-ecomet_subscription_pool:get_workers() ],

  exit(Client, stop),
  timer:sleep(100),

  ok.

% The objects of the initial set are not checked for the stateless subscription.
% The object that is already deleted stays in the query, no commit will ever come for it.
% The verification removes it, the client gets the delete for the object that it has never seen
query_init_not_exists_stateless_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_init_not_exists_stateless_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  [O1, Deleted] = [
    ?OID(ecomet:create_object(#{
      <<".name">> => Name,
      <<".pattern">> => P1,
      <<".folder">> => F,
      <<"f1">> => <<"f1 value">>,
      <<"f2">> => <<"f2 value">>,
      <<"f3">> => 12
    })) || Name <- [<<"object1">>, <<"object2">>]
  ],

  ok = ecomet:delete_object(ecomet:open(Deleted)),

  Client = start_client(<<"system">>),
  timer:sleep(100),

  Deps = [<<"f1">>,<<"f2">>],
  Read =
    fun(Changes, Fields)->
      maps:with(Changes -- (Changes -- Deps),Fields)
    end,

  Q_ref = make_ref(),

  InitSet = lists:foldl(
    fun ecomet_resultset:add_oid/2,
    ecomet_resultset:new(),
    [O1, Deleted]
  ),

  meck:new(ecomet_object, [passthrough]),

  ok = ecomet_subscription_object:init_query(
    Q_ref,
    #subscribe{
      id = id1,
      client = Client,
      rights = is_admin,
      dbs = [root],
      read = Read,
      deps = Deps,
      conditions = {'AND',[
        {<<".folder">>,'=',F},
        {<<"f3">>,'=',12}
      ]},
      params = #{
        stateless => true,
        no_feedback => false
      }
    },
    ecomet_subscription_object:group_by_workers(InitSet)
  ),

  % The stateless client gets no creates
  ?assertEqual([], client_messages(Client)),

  % The workers have neither checked nor read the objects
  [ ?assertEqual(
      [],
      worker_reads(whereis(?NAME(N)))
    ) || N <-ecomet_subscription_pool:get_workers() ],

  meck:unload(ecomet_object),

  % The both objects are in the query
  [ begin
      #state{
        objects = Objects,
        queries = #{
          Q_ref := #query{
            set = Set
          }
        }
      } = sys:get_state(?WORKER(OID)),

      ?assertEqual(
        #object{
          instance = ecomet_object:construct(OID),
          clients = #{
            Client => #o_client{
              access = true,
              subs = #{id1 => true}
            }
          }
        },
        maps:get(OID, Objects)
      ),
      ?assertEqual(true, ecomet_resultset:contains(OID, Set))

    end || OID <- [O1, Deleted] ],

  %-----------Verification-----------------------------------------------
  ?assertEqual(ok, ecomet_subscription_object:verify()),

  % The object that exists takes all the fields of the subscription
  ?assertEqual(
    lists:sort([
      ?SUBSCRIPTION(id1, delete, Deleted, #{}),
      ?SUBSCRIPTION(
        id1,
        update,
        O1,
        #{
          <<"f1">> => <<"f1 value">>,
          <<"f2">> => <<"f2 value">>
        }
      )
    ]),
    client_messages(Client)
  ),

  #state{
    objects = Objects1,
    queries = #{
      Q_ref := #query{
        set = Set1
      }
    }
  } = sys:get_state(?WORKER(Deleted)),

  ?assertEqual(false, maps:is_key(Deleted, Objects1)),
  ?assertEqual(false, ecomet_resultset:contains(Deleted, Set1)),

  % The query is not registered in the query server, remove it from the workers
  ok = ecomet_subscription_object:remove_query_client(Q_ref, Client, id1),

  [ begin
      #state{
        objects = Objects,
        clients = Clients,
        queries = Queries
      } = sys:get_state(?NAME(N)),

      ?assertEqual(false, maps:is_key(Q_ref, Queries)),
      ?assertEqual(false, maps:is_key(O1, Objects)),
      ?assertEqual(false, maps:is_key(Client, Clients))

    end || N <-ecomet_subscription_pool:get_workers() ],

  exit(Client, stop),
  timer:sleep(100),

  ok.

% The initial set of a query is prepared in a separate process. The workers keep the objects
% committed in the meantime and check them when the query gets the set
query_async_init_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_async_init_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  CreateObject =
    fun(Name, F3)->
      ?OID(ecomet:create_object(#{
        <<".name">> => Name,
        <<".pattern">> => P1,
        <<".folder">> => F,
        <<"f1">> => <<Name/binary, " f1">>,
        <<"f3">> => F3
      }))
    end,

  % The objects of the initial set
  [Kept, Updated, Left, Deleted] = [
    CreateObject(Name, 12) || Name <- [<<"kept">>, <<"updated">>, <<"left">>, <<"deleted">>]
  ],
  % The object doesn't satisfy the query yet
  Joined = CreateObject(<<"joined">>, 34),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  Subscribe =
    fun(Client)->
      ecomet_query:subscribe(
        id1,
        [root],
        [<<"f1">>],
        Conditions,
        #{
          stateless => false,
          no_feedback => false,
          client => Client
        }
      )
    end,

  Create =
    fun(OID, Name)->
      ?SUBSCRIPTION(
        id1,
        create,
        OID,
        #{
          <<"f1">> => <<Name/binary, " f1">>
        }
      )
    end,

  mock_query_wait(),

  %-----------The query waits for its initial set------------------------
  ok = Subscribe(Client1),
  Init = init_process(),

  [Q_ref] = ecomet_subscription_query:find(
    #{
      action => create,
      db => root,
      tags => ?NEW_SET([
        {<<".folder">>,F,simple},
        {<<"f3">>,12,simple}
      ])
    }
  ),

  %-----------The commits in the meantime--------------------------------
  ecomet:edit_object(ecomet:open(Updated), #{ <<"f1">> => <<"updated 2 f1">> }),
  ecomet:edit_object(ecomet:open(Left), #{ <<"f3">> => 34 }),
  ok = ecomet:delete_object(ecomet:open(Deleted)),
  ecomet:edit_object(ecomet:open(Joined), #{ <<"f3">> => 12 }),
  Created = CreateObject(<<"created">>, 12),
  Gone = CreateObject(<<"gone">>, 12),
  ok = ecomet:delete_object(ecomet:open(Gone)),
  Other = CreateObject(<<"other">>, 34),

  All = [Kept, Updated, Left, Deleted, Joined, Created, Gone, Other],

  % The workers keep the objects that the query has to check, they don't follow them yet
  Wait = lists:sort([Updated, Left, Joined, Created, Gone]),
  [ begin
      #state{
        objects = Objects,
        queries = Queries
      } = sys:get_state(?NAME(N)),

      ?assertEqual(
        [OID || OID <- Wait, ?WORKER(OID) =:= ?NAME(N)],
        case Queries of
          #{ Q_ref := #wait_query{ set = WaitSet } } -> set_oids(WaitSet);
          _-> []
        end
      ),

      ?assertEqual(#{}, maps:with(All, Objects))

    end || N <-ecomet_subscription_pool:get_workers() ],

  %-----------The other client joins the waiting query-------------------
  ok = Subscribe(Client2),

  {state, QueryServerQueries, _Key2Ref, _Clients} = sys:get_state(ecomet_subscription_query),
  #{
    Q_ref := #init_query{
      subs = Subs,
      pid = Init
    }
  } = QueryServerQueries,
  ?assertEqual(
    lists:sort([{Client1, id1}, {Client2, id1}]),
    lists:sort(maps:keys(Subs))
  ),

  % The clients get nothing until the query has its initial set
  [sys:get_state(?NAME(N)) || N <-ecomet_subscription_pool:get_workers()],
  [ begin
      ok = client_run(Client, fun()-> ok end),
      ?assertEqual([], client_mailbox(Client))
    end || Client <- [Client1, Client2] ],

  %-----------The query gets the initial set-----------------------------
  Init ! release,

  % The clients see the actual objects
  Creates = lists:sort([
    Create(Kept, <<"kept">>),
    Create(Updated, <<"updated 2">>),
    Create(Joined, <<"joined">>),
    Create(Created, <<"created">>)
  ]),
  ?assertEqual(Creates, client_messages(Client1)),
  ?assertEqual(Creates, client_messages(Client2)),

  % The workers follow only the objects that satisfy the query
  InQuery = lists:sort([Kept, Updated, Joined, Created]),
  [ begin
      #state{
        objects = Objects,
        clients = Clients,
        queries = #{
          Q_ref := #query{
            clients = QueryClients,
            set = Set
          }
        }
      } = sys:get_state(?NAME(N)),

      WorkerOIDs = [OID || OID <- InQuery, ?WORKER(OID) =:= ?NAME(N)],
      ?assertEqual(WorkerOIDs, set_oids(Set)),
      ?assertEqual(WorkerOIDs, lists:sort(maps:keys(maps:with(All, Objects)))),

      ?assertEqual(
        #{
          Client1 => #{id1 => true},
          Client2 => #{id1 => true}
        },
        QueryClients
      ),

      ?assertMatch(
        #{
          Client1 := #client{
            rights = is_admin,
            subs = #{
              id1 := #q_sub{
                query = Q_ref
              }
            }
          },
          Client2 := #client{
            rights = is_admin,
            subs = #{
              id1 := #q_sub{
                query = Q_ref
              }
            }
          }
        },
        Clients
      )

    end || N <-ecomet_subscription_pool:get_workers() ],

  %-----------The query follows the commits------------------------------
  ecomet:edit_object(ecomet:open(Left), #{ <<"f3">> => 12 }),

  ?assertEqual([Create(Left, <<"left">>)], client_messages(Client1)),
  ?assertEqual([Create(Left, <<"left">>)], client_messages(Client2)),

  ecomet:edit_object(ecomet:open(Updated), #{ <<"f1">> => <<"updated 3 f1">> }),

  UpdateUpdated = ?SUBSCRIPTION(id1, update, Updated, #{ <<"f1">> => <<"updated 3 f1">> }),
  ?assertEqual([UpdateUpdated], client_messages(Client1)),
  ?assertEqual([UpdateUpdated], client_messages(Client2)),

  ok = ecomet:delete_object(ecomet:open(Created)),

  DeleteCreated = ?SUBSCRIPTION(id1, delete, Created, #{}),
  ?assertEqual([DeleteCreated], client_messages(Client1)),
  ?assertEqual([DeleteCreated], client_messages(Client2)),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

% The query is cancelled when it has lost all its clients before it has got the initial set.
% The workers don't keep the objects for it anymore
query_async_cancel_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_async_cancel_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  CreateObject =
    fun(Name)->
      ?OID(ecomet:create_object(#{
        <<".name">> => Name,
        <<".pattern">> => P1,
        <<".folder">> => F,
        <<"f1">> => <<Name/binary, " f1">>,
        <<"f3">> => 12
      }))
    end,

  O1 = CreateObject(<<"object1">>),

  Client1 = start_client(<<"system">>),
  Client2 = start_client(<<"system">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  Subscribe =
    fun(Client)->
      ecomet_query:subscribe(
        id1,
        [root],
        [<<"f1">>],
        Conditions,
        #{
          stateless => false,
          no_feedback => false,
          client => Client
        }
      )
    end,

  Create =
    fun(OID, Name)->
      ?SUBSCRIPTION(
        id1,
        create,
        OID,
        #{
          <<"f1">> => <<Name/binary, " f1">>
        }
      )
    end,

  Log = #{
    action => create,
    db => root,
    tags => ?NEW_SET([
      {<<".folder">>,F,simple},
      {<<"f3">>,12,simple}
    ])
  },

  AllWorkers = [whereis(?NAME(N)) || N <-ecomet_subscription_pool:get_workers()],
  States0 = [sys:get_state(W) || W <- AllWorkers],
  QueryState0 = sys:get_state(ecomet_subscription_query),

  mock_query_wait(),

  %-----------The client unsubscribes from the waiting query-------------
  ok = Subscribe(Client1),
  Init1 = init_process(),
  [Q1_ref] = ecomet_subscription_query:find(Log),

  O2 = CreateObject(<<"object2">>),

  #state{
    queries = W2_Queries
  } = sys:get_state(whereis(?WORKER(O2))),

  ?assertEqual(
    #wait_query{
      set = ecomet_resultset:add_oid(O2, ecomet_resultset:new())
    },
    maps:get(Q1_ref, W2_Queries)
  ),

  Init1MRef = erlang:monitor(process, Init1),
  ok = ecomet_query:unsubscribe(Client1, id1),

  % The initial set is not needed anymore
  receive
    {'DOWN', Init1MRef, process, Init1, Init1Reason}->
      ?assertEqual(killed, Init1Reason)
  after
    1000->
      error(init_process_is_not_killed)
  end,

  % The query has gone from everywhere
  ?assertEqual(QueryState0, sys:get_state(ecomet_subscription_query)),
  ?assertEqual([], ecomet_subscription_query:find(Log)),
  ?assertEqual(States0, [sys:get_state(W) || W <- AllWorkers]),

  ?assertEqual([], client_messages(Client1)),

  % The workers don't wait for the query anymore
  O3 = CreateObject(<<"object3">>),
  ?assertEqual(States0, [sys:get_state(W) || W <- AllWorkers]),

  %-----------The client dies when its query waits-----------------------
  ok = Subscribe(Client2),
  Init2 = init_process(),
  [Q2_ref] = ecomet_subscription_query:find(Log),
  ?assertNotEqual(Q1_ref, Q2_ref),

  O4 = CreateObject(<<"object4">>),

  #state{
    queries = W4_Queries
  } = sys:get_state(whereis(?WORKER(O4))),

  ?assertEqual(
    #wait_query{
      set = ecomet_resultset:add_oid(O4, ecomet_resultset:new())
    },
    maps:get(Q2_ref, W4_Queries)
  ),

  Init2MRef = erlang:monitor(process, Init2),
  exit(Client2, stop),

  receive
    {'DOWN', Init2MRef, process, Init2, Init2Reason}->
      ?assertEqual(killed, Init2Reason)
  after
    1000->
      error(init_process_is_not_killed)
  end,

  ?assertEqual(QueryState0, sys:get_state(ecomet_subscription_query)),
  ?assertEqual([], ecomet_subscription_query:find(Log)),
  ?assertEqual(States0, [sys:get_state(W) || W <- AllWorkers]),

  %-----------The same query is subscribed again-------------------------
  ok = Subscribe(Client1),
  init_process() ! release,

  ?assertEqual(
    lists:sort([
      Create(O1, <<"object1">>),
      Create(O2, <<"object2">>),
      Create(O3, <<"object3">>),
      Create(O4, <<"object4">>)
    ]),
    client_messages(Client1)
  ),

  [Q3_ref] = ecomet_subscription_query:find(Log),
  ?assertEqual(false, lists:member(Q3_ref, [Q1_ref, Q2_ref])),

  exit(Client1, stop),
  timer:sleep(100),

  ok.

query_wait_test(Config)->

  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  U1 = ?GET(u1,Config),

  ecomet:dirty_login(<<"system">>),

  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"query_wait_test">>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  Client1 = start_client(<<"user1">>),
  timer:sleep(100),

  meck:new(ecomet_subscription_query, [passthrough]),
  meck:expect(ecomet_subscription_query, find, fun(_Log)->[make_ref()] end),

  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 12,
    <<"f4">> => <<"f4 value">>,
    <<"f5">> => 23
  })),

  W1 = whereis(?WORKER(O1)),

  W1_State1 = sys:get_state(W1),
  ?LOGDEBUG("W1_State1 ~p",[W1_State1]),

  #state{
    objects = W1_S1_Objects,
    clients = W1_S1_Clients,
    queries = W1_S1_Queries
  } = W1_State1,

  [Q1_ref] = maps:keys(W1_S1_Queries),

  ?assertEqual(
    #{},
    W1_S1_Objects
  ),

  ?assertEqual(
    #{},
    W1_S1_Clients
  ),

  ?assertEqual(
    #{
      Q1_ref => #wait_query{
        set = ecomet_resultset:add_oid(O1, ecomet_resultset:new())
      }
    },
    W1_S1_Queries
  ),

  % The query is not initialized yet, it has no clients to remove
  ok = ecomet_subscription_object:remove_query_client(Q1_ref, Client1, id1),
  ?assertEqual(W1_State1, sys:get_state(W1)),

  Rights1 = ordsets:from_list([U1, UG1]),

  Deps = [<<"f1">>,<<"f2">>],
  Read =
    fun(Changes, Fields)->
      maps:with(Changes -- (Changes -- Deps),Fields)
    end,

  %---------------Object meets the conditions---------------------------
  ok = ecomet_subscription_object:init_query(
    Q1_ref,
    #subscribe{
      id = id1,
      client = Client1,
      rights = Rights1,
      dbs = [root],
      read = Read,
      deps = Deps,
      conditions = {'AND',[
        {<<".folder">>,'=',F},
        {<<"f3">>,'=',12}
      ]},
      params = #{
        stateless => false,
        no_feedback => false
      }
    },
    ecomet_subscription_object:group_by_workers(ecomet_resultset:new())
  ),
  timer:sleep(100),

  ?assertEqual(
    ?SUBSCRIPTION(
      id1,
      create,
      O1,
      #{
        <<"f1">> => <<"f1 value">>,
        <<"f2">> => <<"f2 value">>
      }
    ),
    from_client(Client1)
  ),

  W1_State2 = sys:get_state(W1),
  ?LOGDEBUG("W1_State2 ~p",[W1_State2]),

  #state{
    objects = W1_S2_Objects,
    clients = W1_S2_Clients,
    queries = W1_S2_Queries
  } = W1_State2,

  #{
    Client1 := #client{
      monitor = W1_S2_C1_MRef
    }
  } = W1_S2_Clients,

  % The worker keeps the client of the query with the rights from its subscription
  ?assertEqual(
    #{
      Client1 => #client{
        monitor = W1_S2_C1_MRef,
        rights = Rights1,
        subs = #{
          id1 => #q_sub{
            fields = Deps,
            read = Read,
            no_feedback = false,
            query = Q1_ref
          }
        }
      }
    },
    W1_S2_Clients
  ),

  ?assertEqual(
    #{
      O1 => #object{
        instance = ecomet_object:construct(O1),
        clients = #{
          Client1 => #o_client{
            access = true,
            subs = #{id1 => true}
          }
        }
      }
    },
    W1_S2_Objects
  ),

  ?assertEqual(
    #{
      Q1_ref => #query{
        dbs = [root],
        conditions = {'AND',[
          {<<".folder">>,'=',F},
          {<<"f3">>,'=',12}
        ]},
        clients = #{
          Client1 => #{
            id1 => true
          }
        },
        set = ecomet_resultset:add_oid(O1, ecomet_resultset:new())
      }
    },
    W1_S2_Queries
  ),

  O2 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object2">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 34
  })),

  W2 = whereis(?WORKER(O2)),

  W2_State3 = sys:get_state(W2),
  ?LOGDEBUG("W2_State3 ~p",[W2_State3]),

  #state{
    objects = W2_S3_Objects,
    clients = W2_S3_Clients,
    queries = W2_S3_Queries
  } = W2_State3,

  [Q2_ref] = maps:keys(maps:remove(Q1_ref,W2_S3_Queries)),

  ?assertEqual(
    #wait_query{
      set = ecomet_resultset:add_oid(O2, ecomet_resultset:new())
    },
    maps:get(Q2_ref, W2_S3_Queries)
  ),

  %---------------Object doesn't meet the conditions---------------------------
  ok = ecomet_subscription_object:init_query(
    Q2_ref,
    #subscribe{
      id = id2,
      client = Client1,
      rights = Rights1,
      dbs = [root],
      read = Read,
      deps = Deps,
      conditions = {'AND',[
        {<<".folder">>,'=',F},
        {<<"f2">>,'=',<<"another value">>}
      ]},
      params = #{
        stateless => false,
        no_feedback => false
      }
    },
    ecomet_subscription_object:group_by_workers(ecomet_resultset:new())
  ),
  timer:sleep(100),

  ?assertEqual(
    message_timeout,
    from_client(Client1, 1000)
  ),

  W2_State4 = sys:get_state(W2),
  ?LOGDEBUG("W2_State4 ~p",[W2_State4]),

  #state{
    objects = W2_S4_Objects,
    clients = W2_S4_Clients,
    queries = W2_S4_Queries
  } = W2_State4,

  ?assertEqual(
    W2_S3_Objects,
    W2_S4_Objects
  ),

  #{
    Client1 := #client{
      monitor = W2_S3_C1_MRef
    }
  } = W2_S3_Clients,

  % The client has got the subscription of the query that has no objects in the worker
  ?assertEqual(
    #{
      Client1 => #client{
        monitor = W2_S3_C1_MRef,
        rights = Rights1,
        subs = #{
          id1 => #q_sub{
            fields = Deps,
            read = Read,
            no_feedback = false,
            query = Q1_ref
          },
          id2 => #q_sub{
            fields = Deps,
            read = Read,
            no_feedback = false,
            query = Q2_ref
          }
        }
      }
    },
    W2_S4_Clients
  ),

  ?assertEqual(
    #query{
      dbs = [root],
      conditions = {'AND',[
        {<<".folder">>,'=',F},
        {<<"f2">>,'=',<<"another value">>}
      ]},
      clients = #{
        Client1 => #{
          id2 => true
        }
      },
      set = ecomet_resultset:new()
    },
    maps:get(Q2_ref, W2_S4_Queries)
  ),

  %---------------The query is cancelled before it is initialized---------------------------
  O3 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object3">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"f1 value">>,
    <<"f2">> => <<"f2 value">>,
    <<"f3">> => 56
  })),

  W3 = whereis(?WORKER(O3)),

  Workers = [whereis(?NAME(N)) || N <-ecomet_subscription_pool:get_workers()],
  States5 = [sys:get_state(W) || W <- Workers],
  ?LOGDEBUG("States5 ~p",[States5]),

  #state{
    queries = W3_S5_Queries
  } = sys:get_state(W3),

  [Q3_ref] = maps:keys(maps:without([Q1_ref, Q2_ref], W3_S5_Queries)),

  ?assertEqual(
    #wait_query{
      set = ecomet_resultset:add_oid(O3, ecomet_resultset:new())
    },
    maps:get(Q3_ref, W3_S5_Queries)
  ),

  ok = ecomet_subscription_object:cancel_query(Q3_ref),

  % Only the worker that keeps the object for the query drops it,
  % the initialized queries are not affected
  ?assertEqual(
    [ if
        W =:= W3 ->
          S#state{
            queries = maps:remove(Q3_ref, W3_S5_Queries)
          };
        true ->
          S
      end || {W, S} <- lists:zip(Workers, States5) ],
    [sys:get_state(W) || W <- Workers]
  ),

  ?assertEqual(
    message_timeout,
    from_client(Client1)
  ),

  % The queries are not registered in the query server, remove them from the workers
  ok = ecomet_subscription_object:remove_query_client(Q1_ref, Client1, id1),
  ok = ecomet_subscription_object:remove_query_client(Q2_ref, Client1, id2),

  [ ?assertEqual(
      #state{
        objects = #{},
        clients = #{},
        queries = #{}
      },
      sys:get_state(W)
    ) || W <- Workers ],

  exit(Client1, stop),
  timer:sleep(100),
  ok.

%%-------------client loop--------------------
start_client(User)->
  Self = self(),
  spawn(fun()->
    ecomet:dirty_login(User),
    ?LOGDEBUG("started client, user ~p",[User]),
    client_loop(Self)
  end).
client_loop(Self)->
  receive
    {Self, client_run, Fun}->
      ?LOGDEBUG("execute client_run"),
      Res = Fun(),
      Self ! {self(), result, Res},
      client_loop(Self);
    Any ->
      Self ! {self(), Any},
      client_loop(Self)
  end.

from_client(Client)->
  from_client(Client, _Timeout=100).
from_client(Client, Timeout)->
  receive
    {Client, Message} -> Message
  after
    Timeout -> message_timeout
  end.

client_run(Client, Fun)->
  Client ! {self(), client_run, Fun},
  receive
    {Client, result, Result} -> Result
  end.

%% The process that prepares the initial set of a query has got the set
%% but it doesn't go on until the test case releases it
mock_query_wait()->
  Self = self(),
  meck:new(ecomet_subscription_object, [passthrough]),
  meck:expect(ecomet_subscription_object, group_by_workers, fun(Set)->
    Self ! {init_query, self()},
    receive
      release -> meck:passthrough([Set])
    end
  end).

init_process()->
  receive
    {init_query, PID}->
      PID
  after
    1000->
      error(init_process_is_not_started)
  end.

set_oids(Set)->
  lists:sort(ecomet_resultset:foldl(fun(OID, Acc)-> [OID|Acc] end, [], Set)).

%% A query subscription is not ready when the subscribe returns. The initial set of the query
%% is prepared in a separate process, the query server sends the query to the workers when it gets the set
wait_queries()->
  {state, Queries, _Key2Ref, _Clients} = sys:get_state(ecomet_subscription_query),
  case [PID || #init_query{pid = PID} <- maps:values(Queries)] of
    []->
      ok;
    InitProcesses->
      [ begin
          MRef = erlang:monitor(process, PID),
          receive
            {'DOWN', MRef, process, PID, _}->
              ok
          end
        end || PID <- InitProcesses ],
      wait_queries()
  end.

%% All the notifications that the client has got so far.
%% A commit puts the notifications into the mailboxes of the workers before it returns,
%% the subscription requests go to the workers through the query server when the queries
%% have got their initial sets. So when they all and the client itself have passed
%% their mailboxes there is nothing left on the way
client_messages(Client)->
  wait_queries(),
  [sys:get_state(?NAME(N)) || N <-ecomet_subscription_pool:get_workers()],
  ok = client_run(Client, fun()-> ok end),
  lists:sort(client_mailbox(Client)).

client_mailbox(Client)->
  case from_client(Client, 0) of
    message_timeout ->
      [];
    Message ->
      [Message | client_mailbox(Client)]
  end.

%% The calls of the worker to the storage since ecomet_object is mocked: the checks
%% of the objects and the reads of their fields. The commits and the test case itself
%% read the objects too, only the calls of the worker are taken
worker_reads(Worker)->
  [
    {Function, Args}
    || {_PID, {ecomet_object, Function, Args}, _Result} <- meck:history(ecomet_object, Worker),
       lists:member(Function, [exists, read_field, read_fields, read_all])
  ].

verify_object_update_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  Unique = integer_to_binary(erlang:unique_integer([positive, monotonic])),
  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"verify_object_update_test_", Unique/binary>>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"verify object update f1 old">>,
    <<"f2">> => <<"verify object update f2">>
  })),

  Client = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id_verify_object_update,
    [root],
    [<<"f1">>, <<"f2">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client
    }
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id_verify_object_update,
      create,
      O,
      #{
        <<"f1">> => <<"verify object update f1 old">>,
        <<"f2">> => <<"verify object update f2">>
      }
    ),
    from_client(Client)
  ),

  Worker = whereis(?WORKER(O)),
  StaleState = sys:get_state(Worker),

  ecomet:edit_object(ecomet:open(O), #{
    <<"f1">> => <<"verify object update f1 new">>
  }),

  ?assertEqual(
    ?SUBSCRIPTION(
      id_verify_object_update,
      update,
      O,
      #{<<"f1">> => <<"verify object update f1 new">>}
    ),
    from_client(Client)
  ),

  sys:replace_state(Worker, fun(_State)-> StaleState end),

  ?assertEqual(ok, ecomet_subscription_object:verify()),
  #state{objects = Objects} = sys:get_state(Worker),

  % The worker doesn't know which updates it has missed,
  % the update carries all the fields of the subscription
  ?assertEqual(
    ?SUBSCRIPTION(
      id_verify_object_update,
      update,
      O,
      #{
        <<"f1">> => <<"verify object update f1 new">>,
        <<"f2">> => <<"verify object update f2">>
      }
    ),
    from_client(Client, 1000)
  ),

  % The worker keeps no fields of the object, only its client
  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Client => #o_client{
          access = true,
          subs = #{id_verify_object_update => true}
        }
      }
    },
    maps:get(O, Objects)
  ),

  exit(Client, stop),
  timer:sleep(100),

  ok.

% The verification doesn't know which updates the worker has missed. The subscriptions
% of the client that keeps the access get all their fields whether they are changed or not,
% the stateless subscription too. The subscription that asks for no fields gets nothing.
% The client that gains the access gets the create, the create carries all the fields by itself
verify_object_refresh_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),

  ecomet:dirty_login(<<"system">>),

  Unique = integer_to_binary(erlang:unique_integer([positive, monotonic])),
  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"verify_object_refresh_test_", Unique/binary>>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"verify object refresh f1">>
  })),

  Admin = start_client(<<"system">>),
  Client = start_client(<<"user2">>),
  timer:sleep(100),

  [ ok = ecomet_query:subscribe(
      ID,
      [root],
      Fields,
      {<<".oid">>,'=',O},
      #{
        stateless => Stateless,
        no_feedback => false,
        client => PID
      }
    ) || {PID, ID, Fields, Stateless} <- [
      {Admin, id_verify_object_refresh, [<<"f1">>, <<"f2">>], false},
      {Admin, id_verify_object_refresh_stateless, [<<"f1">>], true},
      {Admin, id_verify_object_refresh_oid, [<<".oid">>], false},
      % The client has no rights to the object yet
      {Client, id_verify_object_refresh, [<<"f1">>, <<"f2">>], false}
    ]],

  % The object has no f2
  Create = ?SUBSCRIPTION(
    id_verify_object_refresh,
    create,
    O,
    #{
      <<"f1">> => <<"verify object refresh f1">>,
      <<"f2">> => none
    }
  ),

  % The updates that the verification sends, they carry all the fields of the subscriptions
  Refresh = ?SUBSCRIPTION(
    id_verify_object_refresh,
    update,
    O,
    #{
      <<"f1">> => <<"verify object refresh f1">>,
      <<"f2">> => none
    }
  ),
  RefreshStateless = ?SUBSCRIPTION(
    id_verify_object_refresh_stateless,
    update,
    O,
    #{
      <<"f1">> => <<"verify object refresh f1">>
    }
  ),

  ?assertEqual(
    lists:sort([
      Create,
      ?SUBSCRIPTION(id_verify_object_refresh_oid, create, O, #{})
    ]),
    client_messages(Admin)
  ),
  ?assertEqual([], client_messages(Client)),

  Worker = whereis(?WORKER(O)),
  StaleState = sys:get_state(Worker),

  ecomet:edit_object(ecomet:open(O), #{
    <<".readgroups">> => [UG1, UG2]
  }),

  ?assertEqual([Create], client_messages(Client)),
  ?assertEqual([], client_messages(Admin)),

  sys:replace_state(Worker, fun(_State)-> StaleState end),

  ?assertEqual(ok, ecomet_subscription_object:verify()),

  % The admin keeps the access to the object. Nothing has been changed, each of its subscriptions
  % that has the fields gets them all
  ?assertEqual(
    lists:sort([Refresh, RefreshStateless]),
    client_messages(Admin)
  ),
  % The client gains the access, it gets only the create
  ?assertEqual([Create], client_messages(Client)),

  #state{
    objects = Objects
  } = sys:get_state(Worker),

  ?assertEqual(
    #object{
      instance = ecomet_object:construct(O),
      clients = #{
        Admin => #o_client{
          access = true,
          subs = #{
            id_verify_object_refresh => true,
            id_verify_object_refresh_stateless => true,
            id_verify_object_refresh_oid => true
          }
        },
        Client => #o_client{
          access = true,
          subs = #{id_verify_object_refresh => true}
        }
      }
    },
    maps:get(O, Objects)
  ),

  % The state is actual. The client keeps the access now, it gets all the fields
  % of its subscription as the admin does
  ?assertEqual(ok, ecomet_subscription_object:verify()),

  ?assertEqual(
    lists:sort([Refresh, RefreshStateless]),
    client_messages(Admin)
  ),
  ?assertEqual([Refresh], client_messages(Client)),

  exit(Admin, stop),
  exit(Client, stop),
  timer:sleep(100),

  ok.

verify_object_delete_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  Unique = integer_to_binary(erlang:unique_integer([positive, monotonic])),
  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"verify_object_delete_test_", Unique/binary>>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"verify object delete f1">>,
    <<"f2">> => <<"verify object delete f2">>
  })),

  Client = start_client(<<"system">>),
  timer:sleep(100),

  ok = ecomet_query:subscribe(
    id_verify_object_delete,
    [root],
    [<<"f1">>, <<"f2">>],
    {<<".oid">>,'=',O},
    #{
      stateless => false,
      no_feedback => false,
      client => Client
    }
  ),

  ?assertEqual(
    ?SUBSCRIPTION(
      id_verify_object_delete,
      create,
      O,
      #{
        <<"f1">> => <<"verify object delete f1">>,
        <<"f2">> => <<"verify object delete f2">>
      }
    ),
    from_client(Client)
  ),

  Worker = whereis(?WORKER(O)),
  StaleState = sys:get_state(Worker),

  ok = ecomet:delete_object(ecomet:open(O)),

  ?assertEqual(
    ?SUBSCRIPTION(id_verify_object_delete, delete, O, #{}),
    from_client(Client)
  ),

  sys:replace_state(Worker, fun(_State)-> StaleState end),

  ?assertEqual(ok, ecomet_subscription_object:verify()),
  #state{objects = Objects, clients = Clients} = sys:get_state(Worker),

  ?assertEqual(
    ?SUBSCRIPTION(id_verify_object_delete, delete, O, #{}),
    from_client(Client, 1000)
  ),

  ?assertEqual(undefined, maps:get(O, Objects, undefined)),
  ?assertEqual(#{}, Clients),

  exit(Client, stop),
  timer:sleep(100),

  ok.

% The worker doesn't keep the read groups of the object.
% The verification takes them from the object to check the access of its clients,
% the object that is followed only by admins doesn't need it.
% The clients that keep the access get all the fields of their subscriptions
verify_object_rights_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),

  ecomet:dirty_login(<<"system">>),

  Unique = integer_to_binary(erlang:unique_integer([positive, monotonic])),
  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"verify_object_rights_test_", Unique/binary>>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O1 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"verify object rights f1">>
  })),

  O2 = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object2">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"verify object rights f1">>
  })),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  Admin = start_client(<<"system">>),
  timer:sleep(100),

  [ ok = ecomet_query:subscribe(
      id_verify_object_rights,
      [root],
      [<<"f1">>],
      {<<".oid">>,'=',OID},
      #{
        stateless => false,
        no_feedback => false,
        client => Client
      }
    ) || {Client, OID} <- [
      {Client1, O1},
      {Client2, O1},
      % The second object is followed only by the admin
      {Admin, O2}
    ]],

  Create = ?SUBSCRIPTION(
    id_verify_object_rights,
    create,
    O1,
    #{
      <<"f1">> => <<"verify object rights f1">>
    }
  ),
  Delete = ?SUBSCRIPTION(id_verify_object_rights, delete, O1, #{}),

  % The update that the verification sends, it carries all the fields of the subscription
  Refresh =
    fun(OID)->
      ?SUBSCRIPTION(
        id_verify_object_rights,
        update,
        OID,
        #{
          <<"f1">> => <<"verify object rights f1">>
        }
      )
    end,

  ?assertEqual([Create], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),
  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id_verify_object_rights,
        create,
        O2,
        #{
          <<"f1">> => <<"verify object rights f1">>
        }
      )
    ],
    client_messages(Admin)
  ),

  Worker = whereis(?WORKER(O1)),
  StaleState = sys:get_state(Worker),

  ecomet:edit_object(ecomet:open(O1), #{
    <<".readgroups">> => [UG2]
  }),

  ?assertEqual([Delete], client_messages(Client1)),
  ?assertEqual([Create], client_messages(Client2)),

  sys:replace_state(Worker, fun(_State)-> StaleState end),

  meck:new(ecomet_object, [passthrough]),

  ?assertEqual(ok, ecomet_subscription_object:verify()),

  ?assertEqual([Delete], client_messages(Client1)),
  ?assertEqual([Create], client_messages(Client2)),
  % The admin keeps the access to its object
  ?assertEqual([Refresh(O2)], client_messages(Admin)),

  % The read groups are read only for the object that has the clients that are not admins
  ?assertEqual(
    [O1],
    [
      ecomet_object:get_oid(Object)
      || {_PID, {ecomet_object, read_fields, [Object, Fields]}, _Result} <- meck:history(ecomet_object),
         lists:member(<<".readgroups">>, Fields)
    ]
  ),

  meck:unload(ecomet_object),

  #state{
    objects = #{
      O1 := #object{
        clients = ObjectClients
      }
    }
  } = sys:get_state(Worker),

  ?assertEqual(
    #{
      Client1 => #o_client{
        access = false,
        subs = #{id_verify_object_rights => true}
      },
      Client2 => #o_client{
        access = true,
        subs = #{id_verify_object_rights => true}
      }
    },
    ObjectClients
  ),

  % The state is actual. The worker doesn't know it, the clients that have the access
  % get all the fields of their subscriptions again
  ?assertEqual(ok, ecomet_subscription_object:verify()),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual([Refresh(O1)], client_messages(Client2)),
  ?assertEqual([Refresh(O2)], client_messages(Admin)),

  exit(Client1, stop),
  exit(Client2, stop),
  exit(Admin, stop),
  timer:sleep(100),

  ok.

verify_query_add_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  Unique = integer_to_binary(erlang:unique_integer([positive, monotonic])),
  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"verify_query_add_test_", Unique/binary>>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"verify query add f1">>,
    <<"f2">> => <<"verify query add f2">>,
    <<"f3">> => 12
  })),

  Client = start_client(<<"system">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  ok = ecomet_query:subscribe(
    id_verify_query_add,
    [root],
    [<<"f1">>, <<"f2">>],
    Conditions,
    #{
      stateless => false,
      no_feedback => false,
      client => Client
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id_verify_query_add,
      create,
      O,
      #{
        <<"f1">> => <<"verify query add f1">>,
        <<"f2">> => <<"verify query add f2">>
      }
    ),
    from_client(Client)
  ),

  Worker = whereis(?WORKER(O)),
  State0 = #state{
    objects = Objects0,
    queries = Queries0
  } = sys:get_state(Worker),

  [{QueryRef, Query0 = #query{set = QuerySet0}}] = [
    {Ref, Query}
    || {Ref, Query = #query{conditions = QueryConditions}} <- maps:to_list(Queries0),
       QueryConditions =:= Conditions
  ],

  StaleQuery = Query0#query{
    set = ecomet_resultset:remove_oid(O, QuerySet0)
  },
  StaleState = State0#state{
    objects = maps:remove(O, Objects0),
    queries = Queries0#{QueryRef => StaleQuery}
  },
  sys:replace_state(Worker, fun(_State)-> StaleState end),

  ?assertEqual(ok, ecomet_subscription_object:verify()),
  #state{
    objects = Objects1,
    queries = Queries1
  } = sys:get_state(Worker),

  ?assertEqual(
    ?SUBSCRIPTION(
      id_verify_query_add,
      create,
      O,
      #{
        <<"f1">> => <<"verify query add f1">>,
        <<"f2">> => <<"verify query add f2">>
      }
    ),
    from_client(Client, 1000)
  ),

  % The objects are verified after the queries. The object is already in the state,
  % its client has the access and gets all the fields of its subscription once more
  ?assertEqual(
    ?SUBSCRIPTION(
      id_verify_query_add,
      update,
      O,
      #{
        <<"f1">> => <<"verify query add f1">>,
        <<"f2">> => <<"verify query add f2">>
      }
    ),
    from_client(Client)
  ),
  ?assertEqual([], client_messages(Client)),

  #query{set = QuerySet1} = maps:get(QueryRef, Queries1),
  ?assertEqual(true, ecomet_resultset:contains(O, QuerySet1)),

  #object{
    clients = ObjectClients
  } = maps:get(O, Objects1),
  % The subscription of the query is attached to the object again
  ?assertEqual(
    #{
      Client => #o_client{
        access = true,
        subs = #{id_verify_query_add => true}
      }
    },
    ObjectClients
  ),

  exit(Client, stop),
  timer:sleep(100),

  ok.

verify_query_delete_test(Config)->
  P1 = ?GET(p1,Config),

  ecomet:dirty_login(<<"system">>),

  Unique = integer_to_binary(erlang:unique_integer([positive, monotonic])),
  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"verify_query_delete_test_", Unique/binary>>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<"f1">> => <<"verify query delete f1">>,
    <<"f2">> => <<"verify query delete f2">>,
    <<"f3">> => 12
  })),

  Client = start_client(<<"system">>),
  timer:sleep(100),

  Conditions = {'AND',[
    {<<".folder">>,'=',F},
    {<<"f3">>,'=',12}
  ]},

  ok = ecomet_query:subscribe(
    id_verify_query_delete,
    [root],
    [<<"f1">>, <<"f2">>],
    Conditions,
    #{
      stateless => false,
      no_feedback => false,
      client => Client
    }
  ),
  wait_queries(),

  ?assertEqual(
    ?SUBSCRIPTION(
      id_verify_query_delete,
      create,
      O,
      #{
        <<"f1">> => <<"verify query delete f1">>,
        <<"f2">> => <<"verify query delete f2">>
      }
    ),
    from_client(Client)
  ),

  Worker = whereis(?WORKER(O)),
  StaleState = #state{queries = Queries0} = sys:get_state(Worker),

  [{QueryRef, _Query0}] = [
    {Ref, Query}
    || {Ref, Query = #query{conditions = QueryConditions}} <- maps:to_list(Queries0),
       QueryConditions =:= Conditions
  ],

  ecomet:edit_object(ecomet:open(O), #{<<"f3">> => 13}),

  ?assertEqual(
    ?SUBSCRIPTION(id_verify_query_delete, delete, O, #{}),
    from_client(Client)
  ),

  sys:replace_state(Worker, fun(_State)-> StaleState end),

  ?assertEqual(ok, ecomet_subscription_object:verify()),
  #state{
    objects = Objects1,
    queries = Queries1
  } = sys:get_state(Worker),

  ?assertEqual(
    ?SUBSCRIPTION(id_verify_query_delete, delete, O, #{}),
    from_client(Client, 1000)
  ),

  #query{set = QuerySet1} = maps:get(QueryRef, Queries1),
  ?assertEqual(false, ecomet_resultset:contains(O, QuerySet1)),
  ?assertEqual(undefined, maps:get(O, Objects1, undefined)),

  exit(Client, stop),
  timer:sleep(100),

  ok.

% The worker has missed the change of the rights of the object, the access of the clients
% of the query is stale. The worker doesn't keep the rights of the object, it reads them
% and notifies the clients according to their actual access.
% The client that keeps the access gets all the fields of its subscription
verify_query_rights_test(Config)->
  P1 = ?GET(p1,Config),

  UG1 = ?GET(ug1,Config),
  UG2 = ?GET(ug2,Config),

  ecomet:dirty_login(<<"system">>),

  Unique = integer_to_binary(erlang:unique_integer([positive, monotonic])),
  F = ?OID(ecomet:create_object(#{
    <<".name">> => <<"verify_query_rights_test_", Unique/binary>>,
    <<".pattern">> => ?OID(<<"/root/.patterns/.folder">>),
    <<".folder">> => ?OID(<<"/root">>)
  })),

  O = ?OID(ecomet:create_object(#{
    <<".name">> => <<"object1">>,
    <<".pattern">> => P1,
    <<".folder">> => F,
    <<".readgroups">> => [UG1],
    <<"f1">> => <<"verify query rights f1">>,
    <<"f2">> => <<"verify query rights f2">>,
    <<"f3">> => 12
  })),

  Client1 = start_client(<<"user1">>),
  Client2 = start_client(<<"user2">>),
  timer:sleep(100),

  [ ok = ecomet_query:subscribe(
      id_verify_query_rights,
      [root],
      [<<"f1">>, <<"f2">>],
      {'AND',[
        {<<".folder">>,'=',F},
        {<<"f3">>,'=',12}
      ]},
      #{
        stateless => false,
        no_feedback => false,
        client => Client
      }
    ) || Client <- [Client1, Client2] ],

  Create = ?SUBSCRIPTION(
    id_verify_query_rights,
    create,
    O,
    #{
      <<"f1">> => <<"verify query rights f1">>,
      <<"f2">> => <<"verify query rights f2">>
    }
  ),
  Delete = ?SUBSCRIPTION(id_verify_query_rights, delete, O, #{}),

  ?assertEqual([Create], client_messages(Client1)),
  ?assertEqual([], client_messages(Client2)),

  Worker = whereis(?WORKER(O)),
  StaleState = sys:get_state(Worker),

  ecomet:edit_object(ecomet:open(O), #{
    <<".readgroups">> => [UG2]
  }),

  ?assertEqual([Delete], client_messages(Client1)),
  ?assertEqual([Create], client_messages(Client2)),

  sys:replace_state(Worker, fun(_State)-> StaleState end),

  ?assertEqual(ok, ecomet_subscription_object:verify()),

  ?assertEqual([Delete], client_messages(Client1)),
  ?assertEqual([Create], client_messages(Client2)),

  #state{
    objects = #{
      O := #object{
        clients = ObjectClients
      }
    }
  } = sys:get_state(Worker),

  ?assertEqual(
    #{
      Client1 => #o_client{
        access = false,
        subs = #{id_verify_query_rights => true}
      },
      Client2 => #o_client{
        access = true,
        subs = #{id_verify_query_rights => true}
      }
    },
    ObjectClients
  ),

  % The state is actual. The worker doesn't know it, the client that has the access
  % gets all the fields of its subscription again
  ?assertEqual(ok, ecomet_subscription_object:verify()),

  ?assertEqual([], client_messages(Client1)),
  ?assertEqual(
    [
      ?SUBSCRIPTION(
        id_verify_query_rights,
        update,
        O,
        #{
          <<"f1">> => <<"verify query rights f1">>,
          <<"f2">> => <<"verify query rights f2">>
        }
      )
    ],
    client_messages(Client2)
  ),

  exit(Client1, stop),
  exit(Client2, stop),
  timer:sleep(100),

  ok.

verify_noop_test(_Config)->
  AllWorkers = [whereis(?NAME(N)) || N <- ecomet_subscription_pool:get_workers()],
  State0 = [{W, sys:get_state(W)} || W <- AllWorkers],

  ?assertEqual(ok, ecomet_subscription_object:verify()),

  [?assertEqual(State, sys:get_state(W)) || {W, State} <- State0],

  ok.
