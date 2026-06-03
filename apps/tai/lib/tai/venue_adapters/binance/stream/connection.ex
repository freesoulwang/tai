defmodule Tai.VenueAdapters.Binance.Stream.Connection do
  use Tai.Venues.Streams.ConnectionAdapter
  alias Tai.VenueAdapters.Binance.Stream

  @type stream :: Tai.Venues.Stream.t()
  @type venue_id :: Tai.Venue.id()
  @type credential_id :: Tai.Venue.credential_id()
  @type credential :: Tai.Venue.credential()

  @default_snapshot_depth 50
  @listen_key_refresh_interval 30 * 60 * 1000  # 30 minutes

  @spec start_link(
          endpoint: String.t(),
          stream: stream,
          credential: {credential_id, credential} | nil
        ) :: {:ok, pid}
  def start_link(endpoint: endpoint, stream: stream, credential: credential) do
    snapshot_depth = Map.get(stream.venue.opts, :snapshot_depth, @default_snapshot_depth)

    routes = %{
      markets: stream.venue.id |> Stream.RouteOrderBooks.to_name(),
      optional_channels: stream.venue.id |> Stream.ProcessOptionalChannels.to_name(),
      auth: stream.venue.id |> Stream.ProcessAuth.process_name()
    }

    state = %Tai.Venues.Streams.ConnectionAdapter.State{
      venue: stream.venue.id,
      routes: routes,
      channels: stream.venue.channels,
      credential: credential,
      markets: stream.markets,
      quote_depth: stream.venue.quote_depth,
      heartbeat_interval: stream.venue.stream_heartbeat_interval,
      heartbeat_timeout: stream.venue.stream_heartbeat_timeout,
      opts: stream.venue.opts,
      requests: %Tai.Venues.Streams.ConnectionAdapter.Requests{
        next_request_id: 1,
        pending_requests: %{}
      }
    }

    # If we have credentials, get a listen key for user data stream
    ws_endpoint =
      case credential do
        {_id, creds} ->
          case create_listen_key(creds) do
            {:ok, listen_key} ->
              # Schedule listen key refresh
              Process.send_after(self(), {:refresh_listen_key, creds, listen_key}, @listen_key_refresh_interval)
              "#{endpoint}/#{listen_key}"
            {:error, _reason} ->
              endpoint
          end
        nil ->
          endpoint
      end

    name = stream.venue.id |> process_name()
    {:ok, pid} = WebSockex.start_link(ws_endpoint, __MODULE__, state, name: name)

    snapshot_order_books(stream.markets, snapshot_depth)
    {:ok, pid}
  end

  @optional_channels [
    :trades
  ]
  @impl true
  def subscribe(:init, state) do
    if Enum.any?(state.markets) do
      send(self(), {:subscribe, :depth})
    end

    state.channels
    |> Enum.each(fn c ->
      if Enum.member?(@optional_channels, c) do
        send(self(), {:subscribe, c})
      else
        TaiEvents.warning(%Tai.Events.StreamChannelInvalid{
          venue: state.venue,
          name: c,
          available: @optional_channels
        })
      end
    end)

    {:ok, state}
  end

  @impl true
  def subscribe(:depth, state) do
    if Enum.any?(state.markets) do
      channels =
        state.markets
        |> stream_symbols
        |> Enum.map(&"#{&1}@depth@100ms")

      msg =
        %{
          method: "SUBSCRIBE",
          id: state.requests.next_request_id,
          params: channels
        }
        |> Jason.encode!()

      state = state |> add_request()
      {:reply, {:text, msg}, state}
    else
      {:ok, state}
    end
  end

  @impl true
  def subscribe(:trades, state) do
    if Enum.any?(state.markets) do
      channels =
        state.markets
        |> stream_symbols
        |> Enum.map(&"#{&1}@trade")

      msg =
        %{
          method: "SUBSCRIBE",
          id: state.requests.next_request_id,
          params: channels
        }
        |> Jason.encode!()

      state = state |> add_request()
      {:reply, {:text, msg}, state}
    else
      {:ok, state}
    end
  end

  @impl true
  def on_msg(%{"id" => _id, "result" => nil}, _received_at_, state) do
    {:ok, state}
  end

  @impl true
  def on_msg(%{"e" => "depthUpdate"} = msg, received_at_, state) do
    msg |> forward(:markets, received_at_, state)
    {:ok, state}
  end

  # User Data Stream: executionReport (order updates)
  @impl true
  def on_msg(%{"e" => "executionReport"} = msg, received_at_, state) do
    msg |> forward(:auth, received_at_, state)
    {:ok, state}
  end

  # User Data Stream: outboundAccountPosition, balanceUpdate etc
  @impl true
  def on_msg(%{"e" => "outboundAccountPosition"}, _received_at_, state) do
    {:ok, state}
  end

  @impl true
  def on_msg(%{"e" => "balanceUpdate"}, _received_at_, state) do
    {:ok, state}
  end

  @impl true
  def on_msg(msg, received_at_, state) do
    msg |> forward(:optional_channels, received_at_, state)
    {:ok, state}
  end

  # Handle listen key refresh
  @impl true
  def handle_info({:refresh_listen_key, creds, listen_key}, state) do
    case refresh_listen_key(creds, listen_key) do
      :ok ->
        Process.send_after(self(), {:refresh_listen_key, creds, listen_key}, @listen_key_refresh_interval)
      {:error, _reason} ->
        # Retry in 5 seconds
        Process.send_after(self(), {:refresh_listen_key, creds, listen_key}, 5000)
    end

    {:ok, state}
  end

  defp snapshot_order_books(markets, depth) do
    markets
    |> Enum.map(fn product ->
      with {:ok, change_set} <- Stream.Snapshot.fetch(product, depth) do
        change_set |> Tai.Markets.OrderBook.replace()
      else
        {:error, reason} -> raise reason
      end
    end)
  end

  defp stream_symbols(markets) do
    markets
    |> Enum.map(& &1.venue_symbol)
    |> Enum.map(&String.downcase/1)
  end

  defp forward(msg, to, received_at, state) do
    state.routes
    |> Map.fetch!(to)
    |> GenServer.cast({msg, received_at})
  end

  # Binance User Data Stream: create listen key
  defp create_listen_key(creds) do
    url = "https://api.binance.com/api/v3/userDataStream"
    headers = [{"X-MBX-APIKEY", creds.api_key}]

    case HTTPoison.post(url, "", headers) do
      {:ok, %HTTPoison.Response{status_code: 200, body: body}} ->
        case Jason.decode(body) do
          {:ok, %{"listenKey" => listen_key}} -> {:ok, listen_key}
          _ -> {:error, :invalid_response}
        end
      {:ok, %HTTPoison.Response{status_code: code, body: body}} ->
        {:error, {:http_error, code, body}}
      {:error, reason} ->
        {:error, reason}
    end
  end

  # Binance User Data Stream: keepalive (PUT)
  defp refresh_listen_key(creds, listen_key) do
    url = "https://api.binance.com/api/v3/userDataStream"
    headers = [{"X-MBX-APIKEY", creds.api_key}]
    body = URI.encode_query(%{listenKey: listen_key})

    case HTTPoison.put(url, body, headers) do
      {:ok, %HTTPoison.Response{status_code: 200}} -> :ok
      _ -> {:error, :refresh_failed}
    end
  end
end
