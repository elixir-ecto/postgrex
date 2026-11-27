defmodule Postgrex.SCRAMTest do
  use ExUnit.Case, async: true

  test "rejects iteration counts below 1" do
    server_first = "r=#{String.duplicate("a", 32)},s=#{Base.encode64("salt")},i=0"

    assert {:error, %Postgrex.Error{message: "malformed SCRAM message (invalid iteration count)"}} =
             Postgrex.SCRAM.client_final(server_first, {"SCRAM-SHA-256", "n,,", ""},
               password: "pw"
             )
  end
end
