"""
Admin router — User Management + RBAC (Roles & Menus)

Endpoints:
  Menus     : GET/POST /admin/menus, PUT/DELETE /admin/menus/{id}
  Roles     : GET/POST /admin/roles, PUT/DELETE /admin/roles/{id}
              POST /admin/roles/{id}/menus        — assign menus to role
              DELETE /admin/roles/{id}/menus/{mid} — remove menu from role
  Users     : GET /admin/users, GET/PUT /admin/users/{id}
              POST /admin/users/{id}/activate
              POST /admin/users/{id}/deactivate
              POST /admin/users/{id}/change-password
"""
from datetime import datetime
from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.orm import Session

from app.database import get_db
from app.models.models import Menu, Role, RoleMenu, User, AlertCauseMaster, AssetTypeMaster
from app.models.schemas import (
    MenuCreate, MenuUpdate, MenuResponse, MenuTreeResponse,
    RoleCreate, RoleUpdate, RoleResponse, RoleMenuAssign, RoleMenuResponse,
    UserDetailResponse, UserListResponse, UserUpdateRequest,
    ChangePasswordRequest, RoleMinimalResponse, ZoneMinimalResponse,
    DivisionMinimalResponse, UserRegisterRequest,
    AlertCauseCreate, AlertCauseUpdate, AlertCauseResponse, AlertCauseListResponse,
    StandardResponse
)
from app.auth_utils import hash_password, verify_password
from app.rbac_defaults import ensure_default_menus

router = APIRouter(prefix="/admin", tags=["Admin — User Management & RBAC"])


@router.get("/mqtt/status")
def get_mqtt_status():
    """Read-only MQTT ingestion status (counters reset on restart)."""
    from app.database import settings
    from app.services.mqtt_service import mqtt_service  # lazy: keeps admin import light

    if settings.MQTT_RUN_IN_WORKER and settings.QUEUE_ENABLED:
        from app.services.queue_service import queue_service

        published = queue_service.get_published_mqtt_status()
        if published is not None:
            return {"status": True, "message": "Success", "data": published}
    return {"status": True, "message": "Success", "data": mqtt_service.status()}


@router.get("/queue/status")
def get_queue_status():
    """Read-only Redis Streams ingestion queue depth, pending lag, DLQ, and worker status."""
    from app.services.queue_service import queue_service

    return {"status": True, "message": "Success", "data": queue_service.get_queue_status()}


# ── Helper ────────────────────────────────────────────────────────────────────

def _build_user_detail(user: User) -> UserDetailResponse:
    role_menus = []
    if user.role:
        role_menus = [
            RoleMenuResponse(
                menu_id=rm.menu_id,
                menu_name=rm.menu.name,
                menu_slug=rm.menu.slug,
                parent_slug=rm.menu.parent_slug,
                permission=rm.permission,
            )
            for rm in user.role.role_menus
            if rm.menu.is_active
        ]
    return UserDetailResponse(
        id=user.id,
        full_name=user.full_name,
        employee_id=user.employee_id,
        designation=user.designation,
        role_id=user.role_id,
        role_name=user.role.name if user.role else None,
        role_display_name=user.role.display_name if user.role else None,
        zone_id=user.zone_id,
        division_id=user.division_id,
        mobile_number=user.mobile_number,
        email=user.email,
        reporting_officer_id=user.reporting_officer_id,
        is_active=user.is_active,
        created_at=user.created_at,
        menus=role_menus,
        role=RoleMinimalResponse.model_validate(user.role) if user.role else None,
        zone=ZoneMinimalResponse.model_validate(user.zone) if user.zone else None,
        division=DivisionMinimalResponse.model_validate(user.division) if user.division else None,
    )


def _build_menu_tree(menus: List[Menu]) -> List[MenuTreeResponse]:
    children_by_parent: dict[str, list[Menu]] = {}
    roots: list[Menu] = []

    for menu in menus:
        if menu.parent_slug:
            children_by_parent.setdefault(menu.parent_slug, []).append(menu)
        else:
            roots.append(menu)

    def sort_key(menu: Menu):
        return (menu.sort_order or 0, menu.name)

    def as_node(menu: Menu) -> MenuTreeResponse:
        children = sorted(children_by_parent.get(menu.slug, []), key=sort_key)
        return MenuTreeResponse(
            id=menu.id,
            label=menu.name,
            icon=menu.icon,
            sort_order=menu.sort_order or 0,
            roles=menu.roles,
            href=None if children else menu.href,
            children=[as_node(child) for child in children],
        )

    return [as_node(menu) for menu in sorted(roots, key=sort_key)]


# ── Menus ─────────────────────────────────────────────────────────────────────

@router.get("/menus", response_model=StandardResponse[List[MenuResponse]])
def list_menus(
    include_inactive: bool = Query(False),
    db: Session = Depends(get_db),
):
    """List all menu items. Used to populate the menu assignment screen."""
    q = db.query(Menu)
    if not include_inactive:
        q = q.filter(Menu.is_active == True)
    return {
        "status": True,
        "message": "Success",
        "data": q.order_by(Menu.sort_order, Menu.name).all()
    }


@router.get("/menus/tree", response_model=StandardResponse[List[MenuTreeResponse]], response_model_exclude_none=True)
def list_menu_tree(
    include_inactive: bool = Query(False),
    db: Session = Depends(get_db),
):
    """List menu items in the nested shape used by the frontend sidebar and role UI."""
    q = db.query(Menu)
    if not include_inactive:
        q = q.filter(Menu.is_active == True)
    menus = q.order_by(Menu.sort_order, Menu.name).all()
    return {
        "status": True,
        "message": "Success",
        "data": _build_menu_tree(menus)
    }


@router.post("/menus/seed", response_model=StandardResponse[List[MenuResponse]])
def seed_default_menus(db: Session = Depends(get_db)):
    """Create or update the default RDPMS menu master records."""
    ensure_default_menus(db)
    return {
        "status": True,
        "message": "Success",
        "data": db.query(Menu).filter(Menu.is_active == True).order_by(Menu.sort_order, Menu.name).all()
    }


@router.post("/menus", response_model=StandardResponse[MenuResponse], status_code=status.HTTP_201_CREATED)
def create_menu(payload: MenuCreate, db: Session = Depends(get_db)):
    """Create a new menu item."""
    if db.query(Menu).filter(Menu.slug == payload.slug).first():
        raise HTTPException(status_code=409, detail=f"Menu slug '{payload.slug}' already exists")
    menu = Menu(**payload.model_dump())
    db.add(menu)
    db.commit()
    db.refresh(menu)
    return {
        "status": True,
        "message": "Success",
        "data": menu
    }


@router.put("/menus/{menu_id}", response_model=StandardResponse[MenuResponse])
def update_menu(menu_id: int, payload: MenuUpdate, db: Session = Depends(get_db)):
    """Update a menu item."""
    menu = db.query(Menu).filter(Menu.id == menu_id).first()
    if not menu:
        raise HTTPException(status_code=404, detail=f"Menu {menu_id} not found")
    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(menu, field, value)
    db.commit()
    db.refresh(menu)
    return {
        "status": True,
        "message": "Success",
        "data": menu
    }


@router.delete("/menus/{menu_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_menu(menu_id: int, db: Session = Depends(get_db)):
    """Delete a menu item."""
    menu = db.query(Menu).filter(Menu.id == menu_id).first()
    if not menu:
        raise HTTPException(status_code=404, detail=f"Menu {menu_id} not found")
    db.delete(menu)
    db.commit()


# ── Roles ─────────────────────────────────────────────────────────────────────

@router.get("/roles", response_model=StandardResponse[List[RoleResponse]], response_model_exclude_none=True)
def list_roles(db: Session = Depends(get_db)):
    """List all roles with their assigned menus."""
    return {
        "status": True,
        "message": "Success",
        "data": db.query(Role).order_by(Role.level).all()
    }


@router.get("/roles/{role_id}", response_model=StandardResponse[RoleResponse], response_model_exclude_none=True)
def get_role(role_id: int, db: Session = Depends(get_db)):
    role = db.query(Role).filter(Role.id == role_id).first()
    if not role:
        raise HTTPException(status_code=404, detail=f"Role {role_id} not found")
    return {
        "status": True,
        "message": "Success",
        "data": role
    }


@router.post("/roles", response_model=StandardResponse[RoleResponse], status_code=status.HTTP_201_CREATED, response_model_exclude_none=True)
def create_role(payload: RoleCreate, db: Session = Depends(get_db)):
    """
    Create a role and optionally assign menus in one call.

    Example:
    {
      "name": "JE",
      "display_name": "Junior Engineer",
      "level": 2,
      "menus": [
        {"menu_id": 1, "permission": "view"},
        {"menu_id": 3, "permission": "edit"}
      ]
    }
    """
    if db.query(Role).filter(Role.name == payload.name).first():
        raise HTTPException(status_code=409, detail=f"Role '{payload.name}' already exists")

    role_data = payload.model_dump(exclude={"menus"})
    role = Role(**role_data)
    db.add(role)
    db.flush()

    for menu_assign in (payload.menus or []):
        menu = db.query(Menu).filter(Menu.id == menu_assign.menu_id).first()
        if not menu:
            raise HTTPException(status_code=404, detail=f"Menu {menu_assign.menu_id} not found")
        role.role_menus.append(RoleMenu(
            menu_id=menu_assign.menu_id,
            permission=menu_assign.permission,
        ))

    db.commit()
    db.expire(role, ["role_menus"])
    db.refresh(role)
    return {
        "status": True,
        "message": "Success",
        "data": role
    }


@router.put("/roles/{role_id}", response_model=StandardResponse[RoleResponse], response_model_exclude_none=True)
def update_role(role_id: int, payload: RoleUpdate, db: Session = Depends(get_db)):
    """Update role details (not menus — use the menu assignment endpoints for that)."""
    role = db.query(Role).filter(Role.id == role_id).first()
    if not role:
        raise HTTPException(status_code=404, detail=f"Role {role_id} not found")
    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(role, field, value)
    db.commit()
    db.expire(role, ["role_menus"])
    db.refresh(role)
    return {
        "status": True,
        "message": "Success",
        "data": role
    }


@router.delete("/roles/{role_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_role(role_id: int, db: Session = Depends(get_db)):
    """Delete a role. Users with this role will have role_id set to null."""
    role = db.query(Role).filter(Role.id == role_id).first()
    if not role:
        raise HTTPException(status_code=404, detail=f"Role {role_id} not found")
    # Unlink users before deleting
    db.query(User).filter(User.role_id == role_id).update({"role_id": None})
    db.delete(role)
    db.commit()


@router.post("/roles/{role_id}/menus", response_model=StandardResponse[RoleResponse], response_model_exclude_none=True)
def assign_menus_to_role(
    role_id: int,
    payload: List[RoleMenuAssign],
    db: Session = Depends(get_db),
):
    """
    Assign (or update) menus for a role.
    Replaces all existing menu assignments with the new list.

    Send empty list [] to remove all menus from a role.
    """
    role = db.query(Role).filter(Role.id == role_id).first()
    if not role:
        raise HTTPException(status_code=404, detail=f"Role {role_id} not found")

    # Validate all menu_ids first
    for item in payload:
        if not db.query(Menu).filter(Menu.id == item.menu_id).first():
            raise HTTPException(status_code=404, detail=f"Menu {item.menu_id} not found")

    # Replace all assignments using collection directly
    role.role_menus.clear()
    for item in payload:
        role.role_menus.append(RoleMenu(
            menu_id=item.menu_id,
            permission=item.permission,
        ))

    db.commit()
    db.expire(role, ["role_menus"])
    db.refresh(role)
    return {
        "status": True,
        "message": "Success",
        "data": role
    }


@router.delete("/roles/{role_id}/menus/{menu_id}", status_code=status.HTTP_204_NO_CONTENT)
def remove_menu_from_role(role_id: int, menu_id: int, db: Session = Depends(get_db)):
    """Remove a single menu from a role."""
    role = db.query(Role).filter(Role.id == role_id).first()
    if not role:
        raise HTTPException(status_code=404, detail=f"Role {role_id} not found")

    menu = db.query(Menu).filter(Menu.id == menu_id).first()
    if not menu:
        raise HTTPException(status_code=404, detail=f"Menu {menu_id} not found")

    rm = db.query(RoleMenu).filter(
        RoleMenu.role_id == role_id,
        RoleMenu.menu_id == menu_id,
    ).first()
    if not rm:
        raise HTTPException(status_code=404, detail="Menu not assigned to this role")
    db.delete(rm)
    db.commit()


# ── Users ─────────────────────────────────────────────────────────────────────

@router.get("/users", response_model=StandardResponse[UserListResponse])
def list_users(
    zone_id: Optional[int] = Query(None),
    division_id: Optional[int] = Query(None),
    role_id: Optional[int] = Query(None),
    is_active: Optional[bool] = Query(None),
    search: Optional[str] = Query(None, description="Search by name or employee_id"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    db: Session = Depends(get_db),
):
    """List all users with filters. Used by the User Management screen."""
    q = db.query(User)
    if zone_id is not None:
        q = q.filter(User.zone_id == zone_id)
    if division_id is not None:
        q = q.filter(User.division_id == division_id)
    if role_id is not None:
        q = q.filter(User.role_id == role_id)
    if is_active is not None:
        q = q.filter(User.is_active == is_active)
    if search:
        q = q.filter(
            User.full_name.ilike(f"%{search}%") |
            User.employee_id.ilike(f"%{search}%")
        )

    total = q.count()
    total_pages = (total + page_size - 1) // page_size if total else 0
    offset = (page - 1) * page_size
    users = q.order_by(User.full_name).offset(offset).limit(page_size).all()

    return {
        "status": True,
        "message": "Success",
        "data": UserListResponse(
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
            rows=[_build_user_detail(u) for u in users],
        )
    }


@router.get("/users/{user_id}", response_model=StandardResponse[UserDetailResponse])
def get_user(user_id: int, db: Session = Depends(get_db)):
    """Get a single user with their role and menu permissions."""
    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=404, detail=f"User {user_id} not found")
    return {
        "status": True,
        "message": "Success",
        "data": _build_user_detail(user)
    }


@router.put("/users/{user_id}", response_model=StandardResponse[UserDetailResponse])
def update_user(user_id: int, payload: UserUpdateRequest, db: Session = Depends(get_db)):
    """
    Update user details including role assignment.
    This is how Admin assigns a role to a user.
    """
    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=404, detail=f"User {user_id} not found")

    data = payload.model_dump(exclude_unset=True)

    if "password" in data or "confirm_password" in data:
        password = data.pop("password", None)
        confirm_password = data.pop("confirm_password", None)
        if password != confirm_password:
            raise HTTPException(status_code=400, detail="Passwords do not match")
        if password:
            user.hashed_password = hash_password(password)

    if "role_id" in data and data["role_id"] is not None:
        if not db.query(Role).filter(Role.id == data["role_id"]).first():
            raise HTTPException(status_code=404, detail=f"Role {data['role_id']} not found")

    if "email" in data and data["email"] != user.email:
        if db.query(User).filter(User.email == data["email"]).first():
            raise HTTPException(status_code=409, detail="Email already in use")

    for field, value in data.items():
        setattr(user, field, value)

    db.commit()
    db.refresh(user)
    return {
        "status": True,
        "message": "Success",
        "data": _build_user_detail(user)
    }


@router.post("/users/{user_id}/activate", response_model=StandardResponse[UserDetailResponse])
def activate_user(user_id: int, db: Session = Depends(get_db)):
    """Activate a deactivated user account."""
    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=404, detail=f"User {user_id} not found")
    user.is_active = True
    db.commit()
    db.refresh(user)
    return {
        "status": True,
        "message": "Success",
        "data": _build_user_detail(user)
    }


@router.post("/users/{user_id}/deactivate", response_model=StandardResponse[UserDetailResponse])
def deactivate_user(user_id: int, db: Session = Depends(get_db)):
    """Deactivate a user account (soft delete)."""
    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=404, detail=f"User {user_id} not found")
    user.is_active = False
    db.commit()
    db.refresh(user)
    return {
        "status": True,
        "message": "Success",
        "data": _build_user_detail(user)
    }


@router.post("/users/{user_id}/change-password", response_model=StandardResponse[UserDetailResponse])
def change_password(
    user_id: int,
    payload: ChangePasswordRequest,
    db: Session = Depends(get_db),
):
    """Change a user's password. Requires current password verification."""
    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=404, detail=f"User {user_id} not found")
    if not verify_password(payload.current_password, user.hashed_password):
        raise HTTPException(status_code=400, detail="Current password is incorrect")
    if payload.new_password != payload.confirm_new_password:
        raise HTTPException(status_code=400, detail="New passwords do not match")
    user.hashed_password = hash_password(payload.new_password)
    db.commit()
    db.refresh(user)
    return {
        "status": True,
        "message": "Success",
        "data": _build_user_detail(user)
    }


@router.post("/users", response_model=StandardResponse[UserDetailResponse], status_code=status.HTTP_201_CREATED)
def create_user(payload: UserRegisterRequest, db: Session = Depends(get_db)):
    """Create a new user account."""
    if payload.password != payload.confirm_password:
        raise HTTPException(status_code=400, detail="Passwords do not match")

    if db.query(User).filter(User.employee_id == payload.employee_id).first():
        raise HTTPException(status_code=400, detail="Employee ID already registered")

    if db.query(User).filter(User.email == payload.email).first():
        raise HTTPException(status_code=400, detail="Email already registered")

    user = User(
        full_name=payload.full_name,
        employee_id=payload.employee_id,
        designation=payload.designation,
        role_id=payload.role_id,
        zone_id=payload.zone_id,
        division_id=payload.division_id,
        mobile_number=payload.mobile_number,
        email=payload.email,
        hashed_password=hash_password(payload.password),
        reporting_officer_id=payload.reporting_officer_id,
    )
    db.add(user)
    db.commit()
    db.refresh(user)
    return {
        "status": True,
        "message": "Success",
        "data": _build_user_detail(user)
    }


@router.delete("/users/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_user(user_id: int, db: Session = Depends(get_db)):
    """Delete a user account."""
    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=404, detail=f"User {user_id} not found")
    db.delete(user)
    db.commit()


# ─── Alert Causes CRUD ────────────────────────────────────────────────────────

@router.post("/causes", response_model=StandardResponse[AlertCauseResponse], status_code=status.HTTP_201_CREATED)
def create_cause(payload: AlertCauseCreate, db: Session = Depends(get_db)):
    """Create a new Alert Cause."""
    existing = db.query(AlertCauseMaster).filter(AlertCauseMaster.cause_code == payload.cause_code.upper()).first()
    if existing:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Alert cause with code '{payload.cause_code}' already exists"
        )

    if payload.asset_type_id:
        asset_type = db.query(AssetTypeMaster).filter(AssetTypeMaster.asset_type_id == payload.asset_type_id).first()
        if not asset_type:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Asset type with ID '{payload.asset_type_id}' not found"
            )

    cause = AlertCauseMaster(
        cause_code=payload.cause_code.upper(),
        cause_detail=payload.cause_detail,
        asset_type_id=payload.asset_type_id,
        alert_category=payload.alert_category
    )
    db.add(cause)
    db.commit()
    db.refresh(cause)
    return {
        "status": True,
        "message": "Success",
        "data": cause
    }


@router.get("/causes", response_model=StandardResponse[AlertCauseListResponse])
def list_causes(
    asset_type_id: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    db: Session = Depends(get_db)
):
    """List configured Alert Causes with optional filters."""
    q = db.query(AlertCauseMaster)
    if asset_type_id:
        q = q.filter(AlertCauseMaster.asset_type_id == asset_type_id)

    total = q.count()
    total_pages = (total + page_size - 1) // page_size if total else 0
    offset = (page - 1) * page_size
    causes = q.order_by(AlertCauseMaster.cause_code).offset(offset).limit(page_size).all()

    return {
        "status": True,
        "message": "Success",
        "data": AlertCauseListResponse(
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
            rows=causes
        )
    }


@router.put("/causes/{cause_code}", response_model=StandardResponse[AlertCauseResponse])
def update_cause(cause_code: str, payload: AlertCauseUpdate, db: Session = Depends(get_db)):
    """Update an existing Alert Cause."""
    cause = db.query(AlertCauseMaster).filter(AlertCauseMaster.cause_code == cause_code.upper()).first()
    if not cause:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Alert cause with code '{cause_code}' not found"
        )

    data = payload.model_dump(exclude_unset=True)

    if "asset_type_id" in data and data["asset_type_id"] is not None:
        asset_type = db.query(AssetTypeMaster).filter(AssetTypeMaster.asset_type_id == data["asset_type_id"]).first()
        if not asset_type:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Asset type with ID '{data['asset_type_id']}' not found"
            )

    for field, value in data.items():
        setattr(cause, field, value)

    db.commit()
    db.refresh(cause)
    return {
        "status": True,
        "message": "Success",
        "data": cause
    }


@router.delete("/causes/{cause_code}", status_code=status.HTTP_204_NO_CONTENT)
def delete_cause(cause_code: str, db: Session = Depends(get_db)):
    """Delete an Alert Cause."""
    cause = db.query(AlertCauseMaster).filter(AlertCauseMaster.cause_code == cause_code.upper()).first()
    if not cause:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Alert cause with code '{cause_code}' not found"
        )
    db.delete(cause)
    db.commit()


@router.post("/seed-db", response_model=StandardResponse[None])
def seed_database():
    """Trigger seed() execution manually."""
    from seed import seed
    try:
        seed()
        return {"status": True, "message": "Success", "data": None}
    except Exception as e:
        return {"status": False, "message": "Database seeding failed", "data": None}


# ── API Logs ──────────────────────────────────────────────────────────────────

@router.get("/logs", summary="View API request/response logs (admin only)")
def get_api_logs(
    endpoint:    Optional[str]  = Query(None,  description="Filter by endpoint path e.g. /auth/login"),
    method:      Optional[str]  = Query(None,  description="Filter by HTTP method e.g. GET, POST"),
    status_code: Optional[int]  = Query(None,  description="Filter by HTTP status code e.g. 401, 200"),
    employee_id: Optional[str]  = Query(None,  description="Filter by employee_id"),
    from_date:   Optional[str]  = Query(None,  description="Filter from date (YYYY-MM-DD)"),
    to_date:     Optional[str]  = Query(None,  description="Filter to date (YYYY-MM-DD)"),
    limit:       int            = Query(50,    ge=1, le=500, description="Number of records to return"),
    offset:      int            = Query(0,     ge=0, description="Pagination offset"),
    db:          Session        = Depends(get_db),
):
    """
    View API request/response logs for debugging.
    Supports filters: endpoint, method, status_code, employee_id, date range.
    Restricted to admin roles.
    """
    from app.models.models import ApiLog

    query = db.query(ApiLog)

    if endpoint:
        query = query.filter(ApiLog.endpoint.ilike(f"%{endpoint}%"))
    if method:
        query = query.filter(ApiLog.method == method.upper())
    if status_code:
        query = query.filter(ApiLog.status_code == status_code)
    if employee_id:
        query = query.filter(ApiLog.employee_id == employee_id)
    if from_date:
        try:
            query = query.filter(ApiLog.created_at >= datetime.strptime(from_date, "%Y-%m-%d"))
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid from_date format. Use YYYY-MM-DD")
    if to_date:
        try:
            from datetime import timedelta
            query = query.filter(ApiLog.created_at < datetime.strptime(to_date, "%Y-%m-%d") + timedelta(days=1))
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid to_date format. Use YYYY-MM-DD")

    total   = query.count()
    records = query.order_by(ApiLog.created_at.desc()).offset(offset).limit(limit).all()

    data = [
        {
            "id":               r.id,
            "method":           r.method,
            "endpoint":         r.endpoint,
            "query_params":     r.query_params,
            "request_body":     r.request_body,
            "response_body":    r.response_body,
            "status_code":      r.status_code,
            "employee_id":      r.employee_id,
            "ip_address":       r.ip_address,
            "response_time_ms": r.response_time_ms,
            "error_detail":     r.error_detail,
            "created_at":       r.created_at.isoformat() if r.created_at else None,
        }
        for r in records
    ]

    return {
        "status":  True,
        "message": "Success",
        "data": {
            "total":   total,
            "offset":  offset,
            "limit":   limit,
            "records": data,
        }
    }
