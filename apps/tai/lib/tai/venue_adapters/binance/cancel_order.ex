defmodule Tai.VenueAdapters.Binance.CancelOrder do
  @moduledoc """
  Cancel orders for the Binance adapter.

  Binance cancel response includes the final status (CANCELED).
  We trigger a :cancel transition after cancel_accepted to reach terminal state
  without relying on WebSocket.
  """

  alias Tai.Orders.Responses
  alias ExBinance.Spot.Private

  def cancel_order(order, credentials) do
    venue_credentials = struct!(ExBinance.Credentials, credentials)

    order.venue_product_symbol
    |> send_to_venue(order.venue_order_id, venue_credentials)
    |> parse_response(order)
  end

  defdelegate send_to_venue(venue_symbol, order_id, credentials),
    to: ExBinance.Spot.Private,
    as: :cancel_order_by_order_id

  defp parse_response({:ok, %Private.Responses.CancelOrderResponse{} = venue_response}, order) do
    received_at = Tai.Time.monotonic_time()

    response = %Responses.CancelAccepted{
      id: venue_response.order_id,
      received_at: received_at
    }

    # Binance confirms cancellation immediately in the response
    if venue_response.status == "CANCELED" do
      spawn(fn ->
        Process.sleep(100)
        Tai.Orders.OrderTransitionWorker.apply(order.client_id, %{
          last_received_at: Tai.Time.monotonic_to_date_time!(received_at),
          __type__: :cancel
        })
      end)
    end

    {:ok, response}
  end

  defp parse_response({:error, {:not_found, _}}, _order) do
    {:error, :not_found}
  end

  defp parse_response({:error, reason}, _order) do
    {:error, {:unhandled, reason}}
  end
end
