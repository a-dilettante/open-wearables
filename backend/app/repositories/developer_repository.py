from uuid import UUID

from app.database import DbSession
from app.models import Developer
from app.repositories.repositories import CrudRepository
from app.schemas.model_crud.user_management import DeveloperCreateInternal, DeveloperUpdateInternal


class DeveloperRepository(CrudRepository[Developer, DeveloperCreateInternal, DeveloperUpdateInternal]):
    def __init__(self, model: type[Developer]):
        super().__init__(model)

    def get_page_after_id(self, db_session: DbSession, after_id: UUID | None, limit: int) -> list[Developer]:
        """Return a stable primary-key page for large fan-out scans."""
        query = db_session.query(self.model)
        if after_id is not None:
            query = query.filter(self.model.id > after_id)
        return query.order_by(self.model.id).limit(limit).all()
