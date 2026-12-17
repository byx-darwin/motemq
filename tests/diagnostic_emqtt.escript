#!/usr/bin/env escript
%% Run via browser_diagnostic.py with emqtt on the Erlang code path.
-mode(interpret).
main([Mode]) ->
    {ok, _} = application:ensure_all_started(emqtt),
    {ok, Version} = application:get_key(emqtt, vsn),
    Protocol = case os:getenv("MOTEMQ_TEST_PROTOCOL", "5") of
        "4" -> v4;
        "5" -> v5
    end,
    {ok, Client} = emqtt:start_link(#{
        host => os:getenv("MOTEMQ_TEST_HOST", "127.0.0.1"),
        port => list_to_integer(os:getenv("MOTEMQ_TEST_TCP")),
        clientid => <<"emqtt-check">>, proto_ver => Protocol, clean_start => true,
        username => <<"local">>, password => list_to_binary(os:getenv("MOTEMQ_TEST_PASSWORD"))
    }),
    {ok, _} = emqtt:connect(Client),
    run(Mode, Client, Version),
    ok = emqtt:disconnect(Client).

run("exchange", Client, Version) ->
    {ok, _, [2]} = emqtt:subscribe(Client, <<"local/room">>, 2),
    {ok, #{reason_code := 0}} = emqtt:publish(Client, <<"local/sensor">>, <<"{\"temp\":24}">>, 1),
    receive
        {publish, #{topic := <<"local/room">>, qos := 2, payload := <<0, 255, 128>>}} ->
            io:format("emqtt ~s: QoS 1 publish and QoS 2 delivery verified~n", [Version])
    after 10000 -> error(missing_browser_message)
    end;
run("shared", Client, _) ->
    {ok, _, [1]} = emqtt:subscribe(Client, <<"$share/console/local/#">>, 1),
    lists:foreach(fun(_) ->
        receive
            {publish, #{topic := Topic, qos := 1, payload := Topic}} ->
                io:format("job:~s~n", [Topic])
        after 5000 -> error(missing_shared_job)
        end
    end, [1, 2]),
    receive
        {publish, _} -> error(extra_shared_job)
    after 200 -> ok
    end.
