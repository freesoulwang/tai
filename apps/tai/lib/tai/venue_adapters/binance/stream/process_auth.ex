defmodule Tai.VenueAdapters.Binance.Stream.ProcessAuth do
  use GenServer
  alias Tai.VenueAdapters.Binance.Stream

  defmodule State do
    @type venue :: Tai.Venue.id()
    @type t :: %State{venue: venue}

    @enforce_keys ~w[venue]a
    defstruct ~w[venue]a
  end

  @type venue :: Tai.Venue.id()

  def start_link(venue: venue) do
    state = %State{venue: venue}
    name = process_name(venue)
    GenServer.start_link(__MODULE__, state, name: name)
  end

  @spec process_name(venue) :: atom
  def process_name(venue), do: :"#{__MODULE__}_#{venue}"

  @impl true
  def init(state) do
    {:ok, state}
  end

  @impl true
  def handle_cast({%{"e" => "executionReport"} = msg, received_at}, state) do
    Stream.UpdateOrder.apply(msg, received_at, state)
    {:noreply, state}
  end

  @impl true
  def handle_cast({msg, received_at}, state) do
    {:ok, last_received_at} = received_at |> Tai.Time.monotonic_to_date_time()

    TaiEvents.warning(%Tai.Events.StreamMessageUnhandled{
      venue_id: state.venue,
      msg: msg,
      received_at: last_received_at
    })

    {:noreply, state}
  end
end
