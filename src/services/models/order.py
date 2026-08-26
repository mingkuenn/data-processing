from pydantic import BaseModel


class Order(BaseModel):
    # From static csv columns
    # time_open: str
    # time_close: str
    # time_high: str
    # time_low: str
    # name: str
    # open: float
    # high: float
    # low: float
    # close: float
    # volume: float
    # market_cap: float
    # circulating_supply: float
    # timestamp: str

    symbol: str
    open: float
    high: float
    low: float
    close: float
    volume: float

    # For adaptability
    interval: str
    window_start: str
    window_end: str
