defmodule Beat.MixProject do
  use Mix.Project

  def project do
    [
      app: :beat,
      version: "0.1.0",
      elixir: "~> 1.14",
      start_permanent: Mix.env() == :prod,
      deps: [],
      # The Erlang SDK next door is the core; compile it as part of
      # this project so the Elixir wrapper is self-contained.
      erlc_paths: ["../erlang/src"],
      erlc_options: [:debug_info]
    ]
  end

  def application do
    [extra_applications: [:ssl]]
  end
end
