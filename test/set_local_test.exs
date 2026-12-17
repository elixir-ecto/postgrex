defmodule SetLocalTest do
  # Not async: some of these tests disconnect on purpose, which must not race the timing-sensitive
  # connection tests that run concurrently.
  use ExUnit.Case, async: false
  import Postgrex.TestHelper
  import ExUnit.CaptureLog
  alias Postgrex, as: P

  setup do
    opts = [
      database: "postgrex_test",
      transactions: :strict,
      idle: :active,
      backoff_type: :stop,
      max_restarts: 0
    ]

    {:ok, pid} = P.start_link(opts)
    {:ok, [pid: pid]}
  end

  test "set_local settings are visible inside the transaction and revert after it", context do
    settings = [{"my.setting", "a'b\\c"}, {"application_name", "set_local_test"}]

    assert transaction(
             fn conn ->
               assert %{rows: [["a'b\\c", "set_local_test"]]} =
                        P.query!(
                          conn,
                          "SELECT current_setting('my.setting'), current_setting('application_name')",
                          []
                        )

               :ok
             end,
             set_local: settings
           ) == {:ok, :ok}

    assert [["", app]] =
             query(
               "SELECT current_setting('my.setting', true), current_setting('application_name')",
               []
             )

    refute app == "set_local_test"
  end

  test "set_local values are bound, not interpolated", context do
    injection = "x', true); DROP TABLE uniques; --"

    assert transaction(
             fn conn ->
               assert %{rows: [[^injection]]} =
                        P.query!(conn, "SELECT current_setting('my.setting')", [])

               :ok
             end,
             set_local: [{"my.setting", injection}]
           ) == {:ok, :ok}

    assert [[0]] = query("SELECT count(*)::int FROM uniques", [])
  end

  test "a set_config earlier on the search_path does not stand in for the built-in" do
    {:ok, pid} =
      P.start_link(
        database: "postgrex_test",
        parameters: [search_path: "set_local_shadow, pg_catalog"]
      )

    P.query!(pid, "DROP SCHEMA IF EXISTS set_local_shadow CASCADE", [])
    P.query!(pid, "CREATE SCHEMA set_local_shadow", [])

    P.query!(
      pid,
      """
      CREATE FUNCTION set_local_shadow.set_config(text, text, boolean) RETURNS text
      LANGUAGE sql AS 'SELECT ''shadowed''::text'
      """,
      []
    )

    try do
      assert P.transaction(
               pid,
               fn conn -> P.query!(conn, "SELECT current_setting('my.setting')", []).rows end,
               set_local: [{"my.setting", "built-in"}]
             ) == {:ok, [["built-in"]]}
    after
      P.query!(pid, "DROP SCHEMA set_local_shadow CASCADE", [])
    end
  end

  test "isolation opens the transaction at that level", context do
    for {level, expected} <- [
          read_committed: "read committed",
          repeatable_read: "repeatable read",
          serializable: "serializable",
          read_uncommitted: "read uncommitted"
        ] do
      assert transaction(
               fn conn -> P.query!(conn, "SHOW transaction_isolation", []).rows end,
               isolation: level
             ) == {:ok, [[expected]]}
    end
  end

  test "isolation and set_local combine in one BEGIN", context do
    assert transaction(
             fn conn ->
               P.query!(
                 conn,
                 "SELECT current_setting('transaction_isolation'), current_setting('my.setting')",
                 []
               ).rows
             end,
             isolation: :repeatable_read,
             set_local: [{"my.setting", "v"}]
           ) == {:ok, [["repeatable read", "v"]]}
  end

  test "set_local works on a connection that prepares unnamed statements" do
    {:ok, pid} = P.start_link(database: "postgrex_test", prepare: :unnamed)

    assert P.transaction(
             pid,
             fn conn -> P.query!(conn, "SELECT current_setting('my.setting')", []).rows end,
             set_local: [{"my.setting", "unnamed"}]
           ) == {:ok, [["unnamed"]]}

    assert %{rows: [[1]]} = P.query!(pid, "SELECT 1", [])
  end

  test "an empty set_local list is a plain BEGIN", context do
    # Postgres takes an isolation level only before the transaction's first query, so this
    # fails if the empty list still sent a setup SELECT.
    assert {:ok, %Postgrex.Result{command: :set}} =
             transaction(
               fn conn ->
                 P.query!(conn, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", [])
               end,
               set_local: []
             )
  end

  test "a failing set_local disconnects rather than run the body", context do
    Process.flag(:trap_exit, true)

    capture_log(fn ->
      err =
        assert_raise Postgrex.Error, fn ->
          transaction(fn _ -> flunk("body ran") end, set_local: [{"server_version", "1"}])
        end

      assert %{postgres: %{code: :cant_change_runtime_param}} = err

      assert_receive {:EXIT, _, _}
    end)
  end

  test "an invalid isolation disconnects", context do
    Process.flag(:trap_exit, true)

    capture_log(fn ->
      assert_raise Postgrex.Error, ~r/`:isolation` must be one of/, fn ->
        transaction(fn _ -> flunk("body ran") end, isolation: :bogus)
      end

      assert_receive {:EXIT, _, _}
    end)
  end

  test "an invalid set_local disconnects", context do
    Process.flag(:trap_exit, true)

    capture_log(fn ->
      assert_raise Postgrex.Error, ~r/`:set_local` must be/, fn ->
        transaction(fn _ -> flunk("body ran") end, set_local: [my_setting: :value])
      end

      assert_receive {:EXIT, _, _}
    end)
  end

  test "nested transactions ignore set_local and isolation", context do
    assert transaction(fn conn ->
             P.transaction(
               conn,
               fn conn2 ->
                 P.query!(conn2, "SELECT current_setting('my.setting', true)", []).rows
               end,
               set_local: [{"my.setting", "inner"}],
               isolation: :serializable
             )
           end) == {:ok, {:ok, [[nil]]}}
  end
end
