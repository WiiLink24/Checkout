from flask import Blueprint, render_template, abort, send_file, request
from utils.helpers import parse_int, is_public_profile, build_calendar_context
from utils.utils import (
    find_user_by_wii_number,
    normalize_serial,
    extract_serial_prefix,
    extract_linked_wiis,
    build_serial_to_wii_mapping,
    build_viewed_user_info,
    build_unclaimed_user_info,
    format_serial,
)
from channels.nc import (
    fetch_favorites,
    fetch_recommendations,
    fetch_time_played,
    count_recommendations,
    count_time_played,
    serial_has_time_played,
    count_bookmarks,
)
from channels.evc import (
    fetch_user_polls,
    fetch_user_suggestions,
    count_user_polls,
    count_user_suggestions,
)
from channels.cmoc import (
    get_artisan_ids_from_wii_number,
    fetch_contest_submissions,
    count_contest_submissions,
    render_mii_to_url,
)
from channels.tag_generator import generate_user_tag
from utils.achievements import refresh_achievements_for_user
from utils.wiis import build_wii_breakdown, attach_time_breakdown
from channels.friends import (
    is_following,
    fetch_following,
    fetch_followers,
    count_following,
    count_followers,
    resolve_user_cards,
)
from channels.nc import (
    fetch_user_latest_games,
    fetch_user_latest_reviews,
    fetch_user_stats,
)
import config

public_routes_bp = Blueprint("public_routes", __name__)


def get_logged_in_user_info():
    from app import get_logged_in_user_info as get_user

    return get_user()


@public_routes_bp.route("/<friend_code>.png", endpoint="friend_code_tag")
def friend_code_tag(friend_code):
    """Generate a dynamic PNG tag for a user showing their stats and recent games"""
    user_info = get_logged_in_user_info()
    authentik_user = find_user_by_wii_number(normalize_serial(friend_code))
    if not authentik_user or not is_public_profile(authentik_user, user_info):
        abort(404)
    png_io = generate_user_tag(friend_code)

    if png_io is None:
        abort(404)

    return send_file(png_io, mimetype="image/png", as_attachment=False)


@public_routes_bp.route(
    "/<wii_no>/recommendations", endpoint="recommendations_by_serial"
)
def recommendations_by_serial(wii_no):
    wii_no = normalize_serial(wii_no)

    user_info = get_logged_in_user_info()
    authentik_user = find_user_by_wii_number(wii_no)
    if authentik_user:
        if not is_public_profile(authentik_user, user_info):
            return (
                render_template("errors/private_profile.html", user_info=user_info),
                400,
            )
        serial_prefixes, _ = extract_linked_wiis(authentik_user.get("attributes"))
        serial_to_wii = build_serial_to_wii_mapping(authentik_user.get("attributes"))

    if authentik_user and serial_prefixes:
        page = parse_int(request.args.get("page", "1"), 1)
        if page < 1:
            page = 1
        per_page = 30
        offset = (page - 1) * per_page

        sort_by = request.args.get("sort", "recommendation_percent")
        if sort_by not in ("recommendation_percent", "last_recommended"):
            sort_by = "recommendation_percent"

        total_count = count_recommendations(serial_prefixes)
        total_pages = (total_count + per_page - 1) // per_page
        recommendations = fetch_recommendations(
            serial_prefixes,
            sort_by=sort_by,
            limit=per_page,
            offset=offset,
            serial_to_wii=serial_to_wii,
        )

        viewed_user = build_viewed_user_info(authentik_user)

        context = {
            "recommendations": recommendations,
            "user_info": user_info,
            "viewed_user": viewed_user,
            "is_unclaimed": False,
            "base_url": f"/{wii_no}",
            "page": page,
            "total_pages": total_pages,
            "total_count": total_count,
            "sort_by": sort_by,
        }
        return render_template("recommendations.html", **context)

    if authentik_user:
        return (
            render_template("errors/not_linked_external.html", user_info=user_info),
            400,
        )

    serial_prefixes = extract_serial_prefix(wii_no)
    if not serial_has_time_played(serial_prefixes):
        abort(404)

    page = parse_int(request.args.get("page", "1"), 1)
    if page < 1:
        page = 1
    per_page = 30
    offset = (page - 1) * per_page

    sort_by = request.args.get("sort", "recommendation_percent")
    if sort_by not in ("recommendation_percent", "last_recommended"):
        sort_by = "recommendation_percent"

    total_count = count_recommendations(serial_prefixes)
    total_pages = (total_count + per_page - 1) // per_page
    recommendations = fetch_recommendations(
        serial_prefixes, sort_by=sort_by, limit=per_page, offset=offset
    )

    logged_in_user_picture = user_info.get("profile_picture") if user_info else None
    viewed_user = build_unclaimed_user_info(wii_no, logged_in_user_picture)

    context = {
        "recommendations": recommendations,
        "user_info": user_info,
        "viewed_user": viewed_user,
        "is_unclaimed": True,
        "base_url": f"/{wii_no}",
        "page": page,
        "total_pages": total_pages,
        "total_count": total_count,
        "sort_by": sort_by,
    }
    return render_template("recommendations.html", **context)


@public_routes_bp.route("/<wii_no>/time_played", endpoint="time_played_by_serial")
def time_played_by_serial(wii_no):
    wii_no = normalize_serial(wii_no)

    user_info = get_logged_in_user_info()
    authentik_user = find_user_by_wii_number(wii_no)
    if authentik_user:
        if not is_public_profile(authentik_user, user_info):
            return (
                render_template("errors/private_profile.html", user_info=user_info),
                400,
            )
        serial_prefixes, _ = extract_linked_wiis(authentik_user.get("attributes"))
        serial_to_wii = build_serial_to_wii_mapping(authentik_user.get("attributes"))
    if authentik_user and serial_prefixes:
        page = parse_int(request.args.get("page", "1"), 1)
        if page < 1:
            page = 1
        per_page = 30
        offset = (page - 1) * per_page

        sort_by = request.args.get("sort", "time_played")
        if sort_by not in ("time_played", "times_played", "last_played"):
            sort_by = "time_played"

        time_played = fetch_time_played(
            serial_prefixes,
            sort_by=sort_by,
            serial_to_wii=serial_to_wii,
        )
        attach_time_breakdown(time_played, serial_prefixes, serial_to_wii=serial_to_wii)

        total_count = len(time_played)
        total_pages = (total_count + per_page - 1) // per_page
        viewed_user = build_viewed_user_info(authentik_user)

        context = {
            "time_played": time_played[offset : offset + per_page],
            "user_info": user_info,
            "viewed_user": viewed_user,
            "is_unclaimed": False,
            "base_url": f"/{wii_no}",
            "page": page,
            "total_pages": total_pages,
            "total_count": total_count,
            "sort_by": sort_by,
        }
        return render_template("time_played.html", **context)

    if authentik_user:
        return (
            render_template("errors/not_linked_external.html", user_info=user_info),
            400,
        )

    serial_prefixes = extract_serial_prefix(wii_no)
    if not serial_has_time_played(serial_prefixes):
        abort(404)

    page = parse_int(request.args.get("page", "1"), 1)
    if page < 1:
        page = 1
    per_page = 30
    offset = (page - 1) * per_page

    sort_by = request.args.get("sort", "time_played")
    if sort_by not in ("time_played", "times_played", "last_played"):
        sort_by = "time_played"

    total_count = count_time_played(serial_prefixes)
    total_pages = (total_count + per_page - 1) // per_page
    time_played = fetch_time_played(
        serial_prefixes, sort_by=sort_by, limit=per_page, offset=offset
    )
    attach_time_breakdown(time_played, serial_prefixes)

    logged_in_user_picture = user_info.get("profile_picture") if user_info else None
    viewed_user = build_unclaimed_user_info(wii_no, logged_in_user_picture)

    context = {
        "time_played": time_played,
        "user_info": user_info,
        "viewed_user": viewed_user,
        "is_unclaimed": True,
        "base_url": f"/{wii_no}",
        "page": page,
        "total_pages": total_pages,
        "total_count": total_count,
        "sort_by": sort_by,
    }
    return render_template("time_played.html", **context)


@public_routes_bp.route("/<wii_no>/calendar", endpoint="calendar_by_serial")
def calendar_by_serial(wii_no):
    wii_no = normalize_serial(wii_no)

    user_info = get_logged_in_user_info()
    authentik_user = find_user_by_wii_number(wii_no)
    if authentik_user:
        if not is_public_profile(authentik_user, user_info):
            return (
                render_template("errors/private_profile.html", user_info=user_info),
                400,
            )
        serial_prefixes, _ = extract_linked_wiis(authentik_user.get("attributes"))
        serial_to_wii = build_serial_to_wii_mapping(authentik_user.get("attributes"))
    if authentik_user and serial_prefixes:
        viewed_user = build_viewed_user_info(authentik_user)
        context = build_calendar_context(
            serial_prefixes,
            month_param=request.args.get("month"),
            serial_to_wii=serial_to_wii,
        )
        return render_template(
            "calendar.html",
            user_info=user_info,
            viewed_user=viewed_user,
            is_unclaimed=False,
            view_base=f"/{wii_no}/calendar",
            **context,
        )

    if authentik_user:
        return (
            render_template("errors/not_linked_external.html", user_info=user_info),
            400,
        )

    serial_prefixes = extract_serial_prefix(wii_no)
    if not serial_has_time_played(serial_prefixes):
        abort(404)

    logged_in_user_picture = user_info.get("profile_picture") if user_info else None
    viewed_user = build_unclaimed_user_info(wii_no, logged_in_user_picture)

    context = build_calendar_context(
        serial_prefixes, month_param=request.args.get("month")
    )
    return render_template(
        "calendar.html",
        user_info=user_info,
        viewed_user=viewed_user,
        is_unclaimed=True,
        view_base=f"/{wii_no}/calendar",
        **context,
    )


@public_routes_bp.route("/<wii_no>/favorites", endpoint="favorites_by_serial")
def favorites_by_serial(wii_no):
    wii_no = normalize_serial(wii_no)

    user_info = get_logged_in_user_info()
    authentik_user = find_user_by_wii_number(wii_no)

    if authentik_user:
        if not is_public_profile(authentik_user, user_info):
            return (
                render_template("errors/private_profile.html", user_info=user_info),
                400,
            )
        serial_prefixes, _ = extract_linked_wiis(authentik_user.get("attributes"))
        serial_to_wii = build_serial_to_wii_mapping(authentik_user.get("attributes"))

    if authentik_user and serial_prefixes:
        page = parse_int(request.args.get("page", "1"), 1)
        if page < 1:
            page = 1
        per_page = 30
        offset = (page - 1) * per_page

        total_count = count_bookmarks(serial_prefixes)
        total_pages = (total_count + per_page - 1) // per_page

        games = fetch_favorites(
            serial_prefixes, limit=per_page, offset=offset, serial_to_wii=serial_to_wii
        )
        viewed_user = build_viewed_user_info(authentik_user)
        return render_template(
            "favorites.html",
            games=games,
            user_info=user_info,
            viewed_user=viewed_user,
            is_unclaimed=False,
            base_url=f"/{wii_no}",
            page=page,
            total_pages=total_pages,
            total_count=total_count,
        )

    if authentik_user:
        return (
            render_template("errors/not_linked_external.html", user_info=user_info),
            400,
        )

    serial_prefixes = extract_serial_prefix(wii_no)
    if not serial_has_time_played(serial_prefixes):
        abort(404)

    page = parse_int(request.args.get("page", "1"), 1)
    if page < 1:
        page = 1
    per_page = 30
    offset = (page - 1) * per_page

    total_count = count_bookmarks(serial_prefixes)
    total_pages = (total_count + per_page - 1) // per_page

    games = fetch_favorites(serial_prefixes, limit=per_page, offset=offset)
    logged_in_user_picture = user_info.get("profile_picture") if user_info else None
    viewed_user = build_unclaimed_user_info(wii_no, logged_in_user_picture)
    return render_template(
        "favorites.html",
        games=games,
        user_info=user_info,
        viewed_user=viewed_user,
        unclaimed_serial=wii_no,
        is_unclaimed=True,
        base_url=f"/{wii_no}",
        page=page,
        total_pages=total_pages,
        total_count=total_count,
    )


@public_routes_bp.route("/<wii_no>/polls", endpoint="polls_by_serial")
def polls_by_serial(wii_no):
    wii_no = normalize_serial(wii_no)

    user_info = get_logged_in_user_info()
    authentik_user = find_user_by_wii_number(wii_no)
    if authentik_user:
        if not is_public_profile(authentik_user, user_info):
            return (
                render_template("errors/private_profile.html", user_info=user_info),
                400,
            )
        viewed_user = build_viewed_user_info(authentik_user)
        polls_data = fetch_user_polls([wii_no], 30)

        context = {
            "polls": polls_data,
            "user_info": user_info,
            "viewed_user": viewed_user,
            "page_title": "Polls",
            "is_unclaimed": False,
            "base_url": f"/{wii_no}",
        }
        return render_template("polls.html", **context)

    abort(404)


@public_routes_bp.route("/<wii_no>/suggestions", endpoint="suggestions_by_serial")
def suggestions_by_serial(wii_no):
    wii_no = normalize_serial(wii_no)

    user_info = get_logged_in_user_info()
    authentik_user = find_user_by_wii_number(wii_no)
    if authentik_user:
        if not is_public_profile(authentik_user, user_info):
            return (
                render_template("errors/private_profile.html", user_info=user_info),
                400,
            )

        viewed_user = build_viewed_user_info(authentik_user)
        suggestions_data = fetch_user_suggestions([wii_no], 30)

        context = {
            "suggestions": suggestions_data,
            "user_info": user_info,
            "viewed_user": viewed_user,
            "page_title": "Suggestions",
            "is_unclaimed": False,
            "base_url": f"/{wii_no}",
        }
        return render_template("suggestions.html", **context)

    abort(404)


@public_routes_bp.route(
    "/<wii_no>/contest_submissions", endpoint="contest_submissions_by_serial"
)
def contest_submissions_by_serial(wii_no):
    wii_no = normalize_serial(wii_no)

    user_info = get_logged_in_user_info()
    authentik_user = find_user_by_wii_number(wii_no)
    if authentik_user:
        if not is_public_profile(authentik_user, user_info):
            return (
                render_template("errors/private_profile.html", user_info=user_info),
                400,
            )

        viewed_user = build_viewed_user_info(authentik_user)

        page = parse_int(request.args.get("page", "1"), 1)
        if page < 1:
            page = 1
        per_page = 30
        offset = (page - 1) * per_page

        total_count = count_contest_submissions([wii_no])
        total_pages = (total_count + per_page - 1) // per_page

        submissions_data = fetch_contest_submissions(
            [wii_no], limit=per_page, offset=offset
        )

        for submission in submissions_data:
            if submission.get("mii_data"):
                submission["mii_image_url"] = render_mii_to_url(submission["mii_data"])
            else:
                submission["mii_image_url"] = None

        context = {
            "submissions": submissions_data,
            "user_info": user_info,
            "viewed_user": viewed_user,
            "page_title": "Contest Submissions",
            "is_unclaimed": False,
            "base_url": f"/{wii_no}",
            "page": page,
            "total_pages": total_pages,
            "total_count": total_count,
            "artisan_id": next(iter(get_artisan_ids_from_wii_number(wii_no)), None),
        }
        return render_template("contest_submissions.html", **context)

    abort(404)


@public_routes_bp.route("/<friend_code>/", endpoint="friend_code_home")
def friend_code_home(friend_code):
    """Display a user's home page by friend code"""
    user_info = get_logged_in_user_info()

    friend_code_normalized = normalize_serial(friend_code)
    authentik_user = find_user_by_wii_number(friend_code_normalized)
    if not authentik_user:
        abort(404)

    if not is_public_profile(authentik_user, user_info):
        return (
            render_template("errors/private_profile.html", user_info=user_info),
            400,
        )

    serial_prefixes, wii_numbers = extract_linked_wiis(authentik_user.get("attributes"))
    serial_to_wii = build_serial_to_wii_mapping(authentik_user.get("attributes"))
    serial_not_linked = not serial_prefixes

    latest_games = fetch_user_latest_games(
        serial_prefixes, 6, serial_to_wii=serial_to_wii
    )
    latest_favorites = fetch_favorites(serial_prefixes, 5, serial_to_wii=serial_to_wii)
    latest_reviews = fetch_user_latest_reviews(
        serial_prefixes, 6, serial_to_wii=serial_to_wii
    )
    user_stats = fetch_user_stats(serial_prefixes)
    user_counts = {
        "favorites": count_bookmarks(serial_prefixes),
        "games_played": count_time_played(serial_prefixes),
        "polls": count_user_polls(wii_numbers),
        "suggestions": count_user_suggestions(wii_numbers),
        "contest_submissions": count_contest_submissions(wii_numbers),
    }

    viewed_user = build_viewed_user_info(authentik_user)
    wii_breakdown = build_wii_breakdown(
        serial_prefixes, wii_numbers, serial_to_wii=serial_to_wii
    )

    # Follow graph state for the viewed profile's primary Wii
    primary_wii = wii_numbers[0] if wii_numbers else None
    viewer_wii = (
        user_info.get("linked_wii_no", [None])[0]
        if user_info and user_info.get("linked_wii_no")
        else None
    )
    follow_counts = {
        "is_following": bool(
            viewer_wii and primary_wii and is_following(viewer_wii, primary_wii)
        ),
        "follower_count": count_followers(primary_wii),
        "following_count": count_following(primary_wii),
    }

    recent_contests = (
        fetch_contest_submissions(wii_numbers, limit=3) if wii_numbers else []
    )
    recent_polls = (
        fetch_user_polls(wii_numbers, limit=3, db_url=config.evc_db_url)
        if wii_numbers
        else []
    )

    # Render Mii images for recent contests
    for submission in recent_contests:
        submission["mii_image_url"] = (
            render_mii_to_url(submission["mii_data"])
            if submission.get("mii_data")
            else None
        )

    # Refresh the viewed user's achievements if their stored payload is stale
    fresh_payload, _ = refresh_achievements_for_user(authentik_user)
    if fresh_payload:
        viewed_user["achievements"] = fresh_payload

    return render_template(
        "home.html",
        user_info=user_info,
        viewed_user=viewed_user,
        latest_games=latest_games,
        latest_favorites=latest_favorites,
        latest_reviews=latest_reviews,
        user_stats=user_stats,
        user_counts=user_counts,
        wii_breakdown=wii_breakdown,
        recent_contests=recent_contests,
        recent_polls=recent_polls,
        is_unclaimed=False,
        base_url=f"/{friend_code}",
        serial_not_linked=serial_not_linked,
        friend_code=friend_code_normalized,
        **follow_counts,
    )


def _social_by_serial(wii_no, mode):
    wii_no = normalize_serial(wii_no)
    user_info = get_logged_in_user_info()
    authentik_user = find_user_by_wii_number(wii_no)

    if authentik_user:
        if not is_public_profile(authentik_user, user_info):
            return (
                render_template("errors/private_profile.html", user_info=user_info),
                400,
            )
        viewed_user = build_viewed_user_info(authentik_user)
        is_unclaimed = False
    else:
        logged_in_user_picture = user_info.get("profile_picture") if user_info else None
        viewed_user = build_unclaimed_user_info(wii_no, logged_in_user_picture)
        is_unclaimed = True

    codes = fetch_followers(wii_no) if mode == "Followers" else fetch_following(wii_no)
    return render_template(
        "social.html",
        page_title=mode,
        users=resolve_user_cards(codes),
        user_info=user_info,
        viewed_user=viewed_user,
        is_unclaimed=is_unclaimed,
        unclaimed_serial=format_serial(wii_no),
        base_url=f"/{wii_no}",
        follower_count=count_followers(wii_no),
        following_count=count_following(wii_no),
    )


@public_routes_bp.route("/<wii_no>/followers", endpoint="followers_by_serial")
def followers_by_serial(wii_no):
    return _social_by_serial(wii_no, "Followers")


@public_routes_bp.route("/<wii_no>/following", endpoint="following_by_serial")
def following_by_serial(wii_no):
    return _social_by_serial(wii_no, "Following")
