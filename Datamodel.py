from typing import Optional

from pydantic import BaseModel

SECRET_KEY ="extremely_secret_key"

# Request from client
class ClientRequest(BaseModel):
    client_id: str
    port_number: int
    secret_key: str

# Response to client
class ClientResponse(BaseModel):
    success: bool
    reason_code: int
    reason_str: str
    # Optional field in case we want to pass channel names back later
    data: Optional[dict] = None