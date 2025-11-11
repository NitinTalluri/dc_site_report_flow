from pydantic import BaseModel, computed_field


class Payload(BaseModel):
    dc_engagement_id: int
    notification_id: int
    request_id: int
    requested_by: str

    @computed_field
    @property
    def engagement_id(self) -> int:
        return self.dc_engagement_id
