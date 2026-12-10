defmodule LoginTest do
  use ExUnit.Case
  alias Postgrex, as: P
  import ExUnit.CaptureLog

  setup do
    {:ok, [options: [database: "postgrex_test", backoff_type: :stop, max_restarts: 0]]}
  end

  test "login cleartext password", context do
    Process.flag(:trap_exit, true)
    opts = [username: "postgrex_cleartext_pw", password: "postgrex_cleartext_pw"]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "login cleartext password failure", context do
    assert capture_log(fn ->
             opts = [username: "postgrex_cleartext_pw", password: "wrong_password"]
             assert_start_and_killed(opts ++ context[:options])
           end) =~
             ~r"\*\* \(Postgrex.Error\) FATAL (28P01 \(invalid_password\)|28000 \(invalid_authorization_specification\))"
  end

  test "login md5 password", context do
    opts = [username: "postgrex_md5_pw", password: "postgrex_md5_pw"]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "login md5 password failure", context do
    assert capture_log(fn ->
             opts = [username: "postgrex_md5_pw", password: "wrong_password"]
             assert_start_and_killed(opts ++ context[:options])
           end) =~
             ~r"\*\* \(Postgrex.Error\) FATAL (28P01 \(invalid_password\)|28000 \(invalid_authorization_specification\))"
  end

  @tag min_pg_version: "10.0"
  test "login scram password", context do
    # Multiple connections trying to write to empty cache concurrently
    opts = [username: "postgrex_scram_pw", password: "postgrex_scram_pw", pool_size: 10]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])

    # Using cache after it has been set
    opts = [username: "postgrex_scram_pw", password: "postgrex_scram_pw"]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  @tag min_pg_version: "10.0"
  test "login scram password failure", context do
    assert capture_log(fn ->
             opts = [username: "postgrex_scram_pw", password: "wrong_password"]
             assert_start_and_killed(opts ++ context[:options])
           end) =~
             ~r"\*\* \(Postgrex.Error\) FATAL (28P01 \(invalid_password\)|28000 \(invalid_authorization_specification\))"
  end

  test "parameters", context do
    assert {:ok, pid} = P.start_link(context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])

    assert String.match?(P.parameters(pid)["server_version"], ~r"^\d+\.\d+")
  end

  @tag min_pg_version: "9.0"
  test "setting parameters", context do
    assert {:ok, pid} = P.start_link(context[:options])
    assert "" == P.parameters(pid)["application_name"]
    opts = [parameters: [application_name: "postgrex"]]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
    assert "postgrex" == P.parameters(pid)["application_name"]
  end

  test "infinity timeout", context do
    opts = [timeout: :infinity]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  @tag :ssl
  test "ssl", context do
    opts = [ssl: true]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  @tag :ssl
  @tag min_pg_version: "17.0"
  test "ssl with direct negotiation", context do
    opts = [ssl: [verify: :verify_none], ssl_negotiation: :direct]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "ssl with direct negotiation requires the postgresql ALPN protocol", context do
    cert_opts = [key: {:namedCurve, :secp256r1}, digest: :sha256]

    %{server_config: server_config} =
      :public_key.pkix_test_data(%{
        server_chain: %{root: cert_opts, intermediates: [], peer: cert_opts},
        client_chain: %{root: cert_opts, intermediates: [], peer: cert_opts}
      })

    {:ok, listen} = :ssl.listen(0, [active: false] ++ server_config)
    {:ok, {_, port}} = :ssl.sockname(listen)

    server =
      Task.async(fn ->
        {:ok, sock} = :ssl.transport_accept(listen)
        {:ok, sock} = :ssl.handshake(sock)
        :ssl.recv(sock, 0)
      end)

    opts = [
      hostname: "localhost",
      port: port,
      ssl: [verify: :verify_none],
      ssl_negotiation: :direct
    ]

    assert capture_log(fn ->
             assert_start_and_killed(opts ++ context[:options])
           end) =~
             "direct SSL connection was established without ALPN protocol negotiation extension"

    assert {:ok, [?X, 0, 0, 0, 4]} = Task.await(server)
  end

  @tag :ssl
  @tag min_pg_version: "11.0"
  test "login scram password with channel binding required", context do
    opts = [
      username: "postgrex_scram_pw",
      password: "postgrex_scram_pw",
      ssl: [verify: :verify_none],
      channel_binding: :require
    ]

    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  @tag min_pg_version: "10.0"
  test "login scram password with channel binding required without SSL", context do
    assert capture_log(fn ->
             opts = [
               username: "postgrex_scram_pw",
               password: "postgrex_scram_pw",
               channel_binding: :require
             ]

             assert_start_and_killed(opts ++ context[:options])
           end) =~ "channel binding is required"
  end

  @tag :ssl
  @tag min_pg_version: "11.0"
  test "login scram password with channel binding preferred", context do
    opts = [
      username: "postgrex_scram_pw",
      password: "postgrex_scram_pw",
      ssl: [verify: :verify_none],
      channel_binding: :prefer
    ]

    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  @tag :ssl
  @tag min_pg_version: "11.0"
  test "login scram password with channel binding disabled", context do
    opts = [
      username: "postgrex_scram_pw",
      password: "postgrex_scram_pw",
      ssl: [verify: :verify_none],
      channel_binding: :disable
    ]

    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "channel binding required refuses cleartext authentication downgrade", context do
    assert capture_log(fn ->
             opts = [
               username: "postgrex_cleartext_pw",
               password: "postgrex_cleartext_pw",
               channel_binding: :require
             ]

             assert_start_and_killed(opts ++ context[:options])
           end) =~ "channel binding is required"
  end

  test "channel binding required refuses md5 authentication downgrade", context do
    assert capture_log(fn ->
             opts = [
               username: "postgrex_md5_pw",
               password: "postgrex_md5_pw",
               channel_binding: :require
             ]

             assert_start_and_killed(opts ++ context[:options])
           end) =~ "channel binding is required"
  end

  test "scram rejects non-positive iteration counts from server", context do
    for invalid_iter <- ["0", "-1", "abc"] do
      {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
      {:ok, {_, port}} = :inet.sockname(listen)

      server =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen)
          {:ok, _startup} = recv_pg_message(sock, :startup)

          sasl = "SCRAM-SHA-256\0\0"
          :ok = :gen_tcp.send(sock, <<?R, byte_size(sasl) + 8::32, 10::32, sasl::binary>>)

          {:ok, first} = recv_pg_message(sock, :tagged)
          [_, client_nonce] = String.split(first, "n=,r=", parts: 2)
          cont = "r=#{client_nonce}server,s=c2FsdA==,i=#{invalid_iter}"
          :ok = :gen_tcp.send(sock, <<?R, byte_size(cont) + 8::32, 11::32, cont::binary>>)
          {:ok, <<?X, 4::32>>} = :gen_tcp.recv(sock, 5, 1_000)
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      error_log =
        capture_log(fn ->
          opts = [
            hostname: "localhost",
            port: port,
            username: "postgrex_scram_pw",
            password: "postgrex_scram_pw"
          ]

          assert_start_and_killed(opts ++ context[:options])
        end)

      assert error_log =~ "invalid SCRAM iteration count"
      Task.await(server)
    end
  end

  # gen_statem reports (raised in connect/2) are only captured on Elixir v1.17+,
  # and a bug crashes the Logger on v1.17.0/v1.17.1.
  if Version.match?(System.version(), ">= 1.17.2") do
    test "invalid channel_binding option", context do
      Process.flag(:trap_exit, true)
      opts = [channel_binding: :invalid, show_sensitive_data_on_connection_error: true]

      error_log =
        capture_log(fn ->
          Postgrex.start_link(opts ++ context[:options])
          assert_receive {:EXIT, _, :killed}
        end)

      assert error_log =~ "expected :channel_binding to be :prefer, :require or :disable"
    end

    test "invalid ssl_negotiation option", context do
      Process.flag(:trap_exit, true)
      opts = [ssl: true, ssl_negotiation: :invalid, show_sensitive_data_on_connection_error: true]

      error_log =
        capture_log(fn ->
          Postgrex.start_link(opts ++ context[:options])
          assert_receive {:EXIT, _, :killed}
        end)

      assert error_log =~ "expected :ssl_negotiation to be :postgres or :direct"
    end

    test "direct ssl_negotiation without ssl", context do
      Process.flag(:trap_exit, true)
      opts = [ssl_negotiation: :direct, show_sensitive_data_on_connection_error: true]

      error_log =
        capture_log(fn ->
          Postgrex.start_link(opts ++ context[:options])
          assert_receive {:EXIT, _, :killed}
        end)

      assert error_log =~ "ssl_negotiation: :direct requires the :ssl option to be set"
    end
  end

  test "env var defaults", context do
    assert {:ok, pid} = P.start_link(context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "env var default db name", context do
    previous_db_name = System.get_env("PGDATABASE")

    try do
      set_db_name("postgrex_test")
      opts = [] ++ Keyword.delete(context[:options], :database)
      assert {:ok, pid} = P.start_link(opts)
      assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
    after
      set_db_name(previous_db_name)
    end
  end

  test "env var default db name (no such database)", context do
    previous_db_name = System.get_env("PGDATABASE")

    try do
      set_db_name("doesntexist")

      assert capture_log(fn ->
               opts = Keyword.delete(context[:options], :database)
               assert_start_and_killed(opts)
             end)
    after
      set_db_name(previous_db_name)
    end
  end

  test "non-existent database", context do
    assert capture_log(fn ->
             opts = [database: "doesntexist"]
             assert_start_and_killed(opts ++ context[:options])
           end) =~ "** (Postgrex.Error) FATAL 3D000 (invalid_catalog_name)"
  end

  test "non-existent domain", context do
    assert capture_log(fn ->
             opts = [hostname: "doesntexist", connect_timeout: 100]
             assert_start_and_killed(opts ++ context[:options])
           end) =~ ~r"tcp connect \(doesntexist:\d+\): non-existing domain - :nxdomain"
  end

  @tag :unix
  test "unix domain socket connection", context do
    socket = System.get_env("PG_SOCKET_DIR") || "/tmp"

    opts = [socket_dir: socket]

    capture_log(fn ->
      assert {:ok, pid} = P.start_link(opts ++ context[:options])
      assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
    end)
  end

  @tag :unix
  test "non-existent unix domain socket", context do
    assert capture_log(fn ->
             opts = [socket_dir: "/doesntexist"]
             assert_start_and_killed(opts ++ context[:options])
           end) =~
             ~r"tcp connect \(/doesntexist/.s.PGSQL.\d+\): no such file or directory - :enoent"
  end

  @tag :unix
  test "socket precedes socket_dir", context do
    assert capture_log(fn ->
             opts = [socket: "/socketfile", socket_dir: "/socketdir"]
             assert_start_and_killed(opts ++ context[:options])
           end) =~ ~r"tcp connect \(/socketfile\): no such file or directory - :enoent"
  end

  test "after connect function run", context do
    parent = self()
    after_connect = fn conn -> send(parent, P.query(conn, "SELECT 42", [])) end
    opts = [after_connect: after_connect]

    {:ok, _} = P.start_link(opts ++ context[:options])
    assert_receive {:ok, %Postgrex.Result{}}
  end

  test "server type 'any' against a primary instance", context do
    opts = [target_server_type: :any]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "server type 'primary against a primary instance", context do
    opts = [target_server_type: :primary]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "server type 'secondary' against a primary instance", context do
    assert capture_log(fn ->
             opts = [target_server_type: :secondary]
             assert_start_and_killed(opts ++ context[:options])
           end) =~
             ~r"\*\* \(Postgrex.Error\) the server type is not as expected. expected: secondary. actual: primary"
  end

  test "endpoints with one choice", context do
    opts = [endpoints: [{"localhost", 5432}]]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "endpoints with two choices, the first will not accept a connection", context do
    opts = [endpoints: [{"localhost", 5555}, {"localhost", 5432}]]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "endpoints with extra_opts", context do
    opts = [endpoints: [{"localhost", 5555, [ssl: [depth: 3]]}, {"localhost", 5432, [depth: 3]}]]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "server type 'primary' against two primary instances", context do
    opts = [endpoints: [{"localhost", 5432}, {"localhost", 5432}], target_server_type: :primary]
    assert {:ok, pid} = P.start_link(opts ++ context[:options])
    assert {:ok, %Postgrex.Result{}} = P.query(pid, "SELECT 123", [])
  end

  test "server type 'secondary' against two primary instances", context do
    message =
      capture_log(fn ->
        opts = [
          endpoints: [{"localhost", 5432}, {"localhost", 5432}],
          target_server_type: :secondary
        ]

        assert_start_and_killed(opts ++ context[:options])
      end)

    assert message =~
             "** (Postgrex.Error) failed to establish connection to multiple endpoints:\n\n"

    assert message =~
             "  * localhost:5432: (Postgrex.Error) the server type is not as expected. expected: secondary. actual: primary\n"
  end

  test "outputs an error message per attempted endpoint when more than one endpoint is used",
       context do
    message =
      capture_log(fn ->
        opts = [
          endpoints: [{"doesntexist", 5432}, {"localhost", 5555}],
          connect_timeout: 100
        ]

        assert_start_and_killed(opts ++ context[:options])
      end)

    assert message =~
             "** (Postgrex.Error) failed to establish connection to multiple endpoints:\n\n"

    assert message =~
             "  * doesntexist:5432: (DBConnection.ConnectionError) tcp connect (doesntexist:5432): non-existing domain - :nxdomain\n"

    assert message =~
             "  * localhost:5555: (DBConnection.ConnectionError) tcp connect (localhost:5555): connection refused - :econnrefused\n"
  end

  test "outputs a single error message when only one endpoint is used", context do
    message =
      capture_log(fn ->
        opts = [endpoints: [{"doesntexist", 5432}], connect_timeout: 100]
        assert_start_and_killed(opts ++ context[:options])
      end)

    refute message =~
             "** (Postgrex.Error) failed to establish connection to multiple endpoints:\n\n"

    assert message =~
             "** (DBConnection.ConnectionError) tcp connect (doesntexist:5432): non-existing domain - :nxdomain\n"
  end

  test "translates provided port number to integer" do
    assert 123 == P.Utils.default_opts(port: "123")[:port]
  end

  test "defaults to PGPORT if no port number is provided" do
    previous_port = System.get_env("PGPORT")

    try do
      set_port_number("12345")
      assert 12345 == P.Utils.default_opts([])[:port]
    after
      set_port_number(previous_port)
    end
  end

  test "ignores PGPORT if non existent" do
    opts = []
    previous_port = System.get_env("PGPORT")

    try do
      System.delete_env("PGPORT")
      assert nil == P.Utils.default_opts(opts)[:port]
    after
      set_port_number(previous_port)
    end
  end

  test "ignores PGPORT if port is given" do
    previous_port = System.get_env("PGPORT")

    try do
      set_port_number("12345")
      opts = Postgrex.Utils.default_opts(port: "6432")
      assert Keyword.get(opts, :port) == 6432
    after
      set_port_number(previous_port)
    end
  end

  defp assert_start_and_killed(opts) do
    Process.flag(:trap_exit, true)

    case P.start_link(opts) do
      {:ok, pid} -> assert_receive {:EXIT, ^pid, :killed}, 5_000
      {:error, :killed} -> :ok
    end
  end

  defp recv_pg_message(sock, :startup) do
    {:ok, <<len::32>>} = recv_exact(sock, 4, <<>>)
    {:ok, body} = recv_exact(sock, len - 4, <<>>)
    {:ok, body}
  end

  defp recv_pg_message(sock, :tagged) do
    {:ok, <<_type, len::32>>} = recv_exact(sock, 5, <<>>)
    {:ok, body} = recv_exact(sock, len - 4, <<>>)
    {:ok, body}
  end

  defp recv_exact(_sock, 0, acc), do: {:ok, acc}

  defp recv_exact(sock, remaining, acc) do
    case :gen_tcp.recv(sock, remaining, 1_000) do
      {:ok, data} ->
        if byte_size(data) == remaining do
          {:ok, acc <> data}
        else
          recv_exact(sock, remaining - byte_size(data), acc <> data)
        end

      error ->
        error
    end
  end

  defp set_port_number(nil) do
    System.delete_env("PGPORT")
  end

  defp set_port_number(port) when is_binary(port) do
    System.put_env("PGPORT", port)
  end

  defp set_db_name(nil) do
    System.delete_env("PGDATABASE")
  end

  defp set_db_name(db_name) when is_binary(db_name) do
    System.put_env("PGDATABASE", db_name)
  end
end
