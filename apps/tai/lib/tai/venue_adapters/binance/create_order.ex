defmodule Tai.VenueAdapters.Binance.CreateOrder do
  @moduledoc """
  Create orders for the Binance adapter.
  
  For IOC/FOK orders, Binance returns the final status (FILLED/EXPIRED) 
  directly in the create response. We propagate this to Tai via 
  CreateAccepted with additional fill metadata, so the Worker can 
  trigger the appropriate transition without relying on WebSocket.
  """

  alias ExBinance.Spot.Private

  @limit "LIMIT"

  def create_order(%Tai.Orders.Order{side: side, type: :limit} = order, credentials) do
    venue_time_in_force = order.time_in_force |> to_venue_time_in_force
    venue_side = side |> Atom.to_string() |> String.upcase()
    credentials = struct!(ExBinance.Credentials, credentials)

    %Private.Requests.CreateOrderRequest{
      new_client_order_id: order.client_id,
      symbol: order.venue_product_symbol,
      side: venue_side,
      type: @limit,
      quantity: order.qty,
      price: order.price,
      time_in_force: venue_time_in_force
    }
    |> Private.create_order(credentials)
    |> parse_response(order)
  end

  defp to_venue_time_in_force(:gtc), do: "GTC"
  defp to_venue_time_in_force(:fok), do: "FOK"
  defp to_venue_time_in_force(:ioc), do: "IOC"

  defp parse_response(
         {:ok, %Private.Responses.CreateOrderResponse{} = binance_response},
         order
       ) do
    received_at = Tai.Time.monotonic_time()

    venue_timestamp =
      binance_response.transact_time |> DateTime.from_unix!(:millisecond)

    venue_order_id = binance_response.order_id |> Integer.to_string()

    response = %Tai.Orders.Responses.CreateAccepted{
      id: venue_order_id,
      venue_timestamp: venue_timestamp,
      received_at: received_at
    }

    # For IOC/FOK, Binance returns final status immediately.
    # Schedule a follow-up transition if order is already terminal.
    maybe_apply_terminal_transition(binance_response, order.client_id, received_at, venue_timestamp)

    {:ok, response}
  end

  defp parse_response({:error, :timeout} = error, _) do
    error
  end

  defp parse_response({:error, :connect_timeout} = error, _) do
    error
  end

  defp parse_response({:error, {:new_order_rejected, "Account has insufficient balance" <> _}}, _) do
    {:error, :insufficient_balance}
  end

  defp parse_response({:error, reason}, _) do
    {:error, {:unhandled, reason}}
  end

  # If the create response already shows a terminal state, apply the transition
  # after a short delay to ensure create_accepted is processed first.
  defp maybe_apply_terminal_transition(response, client_id, received_at, venue_timestamp) do
    case response.status do
      "FILLED" ->
        cumulative_qty = Decimal.new(response.executed_qty)
        spawn(fn ->
          # Small delay to ensure create_accepted transition is applied first
          Process.sleep(100)
          Tai.Orders.OrderTransitionWorker.apply(client_id, %{
            venue_order_id: Integer.to_string(response.order_id),
            cumulative_qty: cumulative_qty,
            last_received_at: Tai.Time.monotonic_to_date_time!(received_at),
            last_venue_timestamp: venue_timestamp,
            __type__: :fill
          })
        end)

      "EXPIRED" ->
        spawn(fn ->
          Process.sleep(100)
          Tai.Orders.OrderTransitionWorker.apply(client_id, %{
            last_received_at: Tai.Time.monotonic_to_date_time!(received_at),
            last_venue_timestamp: venue_timestamp,
            __type__: :expire
          })
        end)

      "PARTIALLY_FILLED" ->
        cumulative_qty = Decimal.new(response.executed_qty)
        leaves_qty = Decimal.sub(Decimal.new(response.orig_qty), cumulative_qty)
        spawn(fn ->
          Process.sleep(100)
          Tai.Orders.OrderTransitionWorker.apply(client_id, %{
            venue_order_id: Integer.to_string(response.order_id),
            cumulative_qty: cumulative_qty,
            leaves_qty: leaves_qty,
            last_received_at: Tai.Time.monotonic_to_date_time!(received_at),
            last_venue_timestamp: venue_timestamp,
            __type__: :partial_fill
          })
        end)

      _ ->
        # NEW or other: wait for WebSocket executionReport
        :ok
    end
  end
end
