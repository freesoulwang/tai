defmodule Tai.VenueAdapters.Binance.Stream.UpdateOrder do
  @moduledoc """
  Process Binance executionReport events from User Data Stream.

  Binance executionReport fields:
    "X" => orderStatus: NEW, PARTIALLY_FILLED, FILLED, CANCELED, EXPIRED, REJECTED
    "c" => clientOrderId (our client_id)
    "i" => orderId (venue_order_id)
    "z" => cumulativeFilledQty
    "q" => origQty (leaves_qty = origQty - cumFilledQty)
  """

  def apply(
        %{"X" => order_status, "c" => client_order_id, "i" => order_id} = msg,
        received_at,
        state
      ) do
    {:ok, last_received_at} = received_at |> Tai.Time.monotonic_to_date_time()

    venue_order_id = Integer.to_string(order_id)

    # Binance "T" is trade time in ms
    venue_timestamp =
      case Map.get(msg, "T") do
        nil -> DateTime.utc_now()
        ts -> DateTime.from_unix!(ts, :millisecond)
      end

    with {:ok, type} <- transition_type(order_status) do
      merged_attrs =
        transition_attrs(msg, type)
        |> Map.put(:venue_order_id, venue_order_id)
        |> Map.put(:last_received_at, last_received_at)
        |> Map.put(:last_venue_timestamp, venue_timestamp)
        |> Map.put(:__type__, type)

      Tai.Orders.OrderTransitionWorker.apply(client_order_id, merged_attrs)
    else
      {:error, :unhandled} ->
        warn_unhandled(msg, last_received_at, state)
    end
  end

  def apply(msg, received_at, state) do
    {:ok, last_received_at} = received_at |> Tai.Time.monotonic_to_date_time()
    warn_unhandled(msg, last_received_at, state)
  end

  defp transition_type("NEW"), do: {:ok, :open}
  defp transition_type("PARTIALLY_FILLED"), do: {:ok, :partial_fill}
  defp transition_type("FILLED"), do: {:ok, :fill}
  defp transition_type("CANCELED"), do: {:ok, :cancel}
  defp transition_type("EXPIRED"), do: {:ok, :expire}
  defp transition_type("REJECTED"), do: {:ok, :reject}
  defp transition_type(_), do: {:error, :unhandled}

  defp transition_attrs(msg, type) do
    case type do
      t when t in [:cancel, :expire, :reject] ->
        %{}

      :open ->
        %{
          cumulative_qty: cumulative_qty(msg),
          leaves_qty: leaves_qty(msg)
        }

      :partial_fill ->
        %{
          cumulative_qty: cumulative_qty(msg),
          leaves_qty: leaves_qty(msg)
        }

      :fill ->
        %{
          cumulative_qty: cumulative_qty(msg)
        }
    end
  end

  defp cumulative_qty(%{"z" => cum_qty}) do
    Decimal.new(cum_qty)
  end

  defp leaves_qty(%{"q" => orig_qty, "z" => cum_qty}) do
    Decimal.sub(Decimal.new(orig_qty), Decimal.new(cum_qty))
  end

  defp warn_unhandled(msg, last_received_at, state) do
    TaiEvents.warning(%Tai.Events.StreamMessageOrderUpdateUnhandled{
      venue_id: state.venue,
      msg: msg,
      received_at: last_received_at
    })
  end
end
