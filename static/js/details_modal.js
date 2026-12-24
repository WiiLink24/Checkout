(function () {
    const modal = document.getElementById("detailsModal");
    const panelEl = document.getElementById("detailsPanel");
    const overlayEl = document.getElementById("modalOverlay");
    const headerContentEl = document.getElementById("modalHeaderContent");
    const chipRowEl = document.getElementById("modalChipRow");
    const leftColumnEl = document.getElementById("modalLeftColumn");
    const rightColumnEl = document.getElementById("modalRightColumn");
    const synopsisSectionEl = document.getElementById("modalSynopsisSection");
    const inputControlsWrapEl = document.getElementById("modalInputControlsWrap");
    const inputControlsText = document.getElementById("inputControlsText");
    let closeTimer = null;
    const synopsisEl = document.getElementById("modalSynopsis");
    const coverEl = document.getElementById("modalCover");
    const coverBackdropEl = document.getElementById("modalCoverBackdrop");
    const titleDetailEl = document.getElementById("modalTitleDetail");
    const gameIdDetailEl = document.getElementById("modalGameIdDetail");
    const releaseWrapEl = document.getElementById("modalReleaseWrap");
    const releaseEl = document.getElementById("modalRelease");
    const ratingWrapEl = document.getElementById("modalRatingWrap");
    const ratingImgEl = document.getElementById("modalRatingImg");
    const genreTagEl = document.getElementById("modalGenreTag");
    const publisherTagEl = document.getElementById("modalPublisherTag");
    const publisherTextEl = document.getElementById("modalPublisherText");
    const developerTagEl = document.getElementById("modalDeveloperTag");
    const developerTextEl = document.getElementById("modalDeveloperText");

    if (!modal) {
        return;
    }

    coverEl.addEventListener("error", () => {
        if (coverEl.style.display === "none") {
            headerContentEl.classList.remove("sm:ml-[200px]");
        }
    });

    let scrollLocked = false;
    let lockedScrollY = 0;

    function lockPageScroll() {
        if (scrollLocked) return;
        scrollLocked = true;
        lockedScrollY = window.scrollY;
        document.documentElement.classList.add("overflow-hidden");
        document.body.classList.add("overflow-hidden");
        document.body.style.position = "fixed";
        document.body.style.top = `-${lockedScrollY}px`;
        document.body.style.width = "100%";
    }

    function unlockPageScroll() {
        if (!scrollLocked) return;
        scrollLocked = false;
        document.documentElement.classList.remove("overflow-hidden");
        document.body.classList.remove("overflow-hidden");
        document.body.style.position = "";
        document.body.style.top = "";
        document.body.style.width = "";
        window.scrollTo(0, lockedScrollY);
    }

    let currentGameId = "";
    let currentSource = "recommendations";
    let currentFavoriteCount = null;

    async function loadAverages() {
        if (!currentGameId) return;

        // Load all data regardless of source
        await loadRecommendationStats();
        await loadPlaytimeStats();
        loadFavoritesStats();
    }


    function loadFavoritesStats() {
        const favoriteCountText = document.getElementById("favoriteCountText");

        const displayCount = currentFavoriteCount !== undefined && currentFavoriteCount !== null ? currentFavoriteCount : "-";
        favoriteCountText.textContent = displayCount;

        // Show all sections
        document.getElementById("recommendationStatsSection").style.display = "block";
        document.getElementById("timePlayedStatsSection").style.display = "block";
        document.getElementById("favoritesStatsSection").style.display = "block";
    }

    async function loadRecommendationStats() {
        if (!currentGameId) return;
        const gender = document.getElementById("avgGender").value;
        const ageMin = document.getElementById("avgAgeMin").value;
        const ageMax = document.getElementById("avgAgeMax").value;
        const params = new URLSearchParams({ game_id: currentGameId });
        if (gender) params.append("gender", gender);
        if (ageMin) params.append("age_min", ageMin);
        if (ageMax) params.append("age_max", ageMax);

        const summary = document.getElementById("modalAvgSummary");
        summary.textContent = "Loading...";
        try {
            const response = await fetch(`/recommendations/averages?${params.toString()}`);
            const data = await response.json();
            if (data && data.favorite_count !== undefined && data.favorite_count !== null) {
                currentFavoriteCount = Number(data.favorite_count);
            }
            if (!data || !data.total) {
                summary.textContent = "No community data for this game.";
                document.getElementById("avgScoreText").textContent = "-";
                document.getElementById("avgAppealText").textContent = "-";
                document.getElementById("avgMoodText").textContent = "-";
                document.getElementById("avgFriendText").textContent = "-";
                document.getElementById("avgAppealLabel").textContent = "-";
                document.getElementById("avgMoodLabel").textContent = "-";
                document.getElementById("avgFriendLabel").textContent = "-";
                document.getElementById("avgScoreBar").style.width = "0%";
                document.getElementById("avgAppealBar").style.width = "0%";
                document.getElementById("avgMoodBar").style.width = "0%";
                document.getElementById("avgFriendBar").style.width = "0%";
                return;
            }

            const avgScore = Math.round(Number(data.avg_score || 0));
            const appealPct = Math.round(Number(data.avg_appeal || 0) * 100);
            const moodPct = Math.round(Number(data.avg_mood || 0) * 100);
            const friendPct = Math.round(Number(data.avg_friend || 0) * 100);

            summary.textContent = `${data.total} ratings for this game`;
            document.getElementById("avgScoreText").textContent = `${avgScore}%`;
            document.getElementById("avgAppealText").textContent = `${appealPct}%`;
            document.getElementById("avgMoodText").textContent = `${moodPct}%`;
            document.getElementById("avgFriendText").textContent = `${friendPct}%`;
            const avgScoreBar = document.getElementById("avgScoreBar");
            const avgScoreText = document.getElementById("avgScoreText");
            avgScoreBar.style.width = `${avgScore}%`;
            if (avgScore >= 80) {
                avgScoreBar.className = "h-full rounded-full flex items-center justify-end bg-emerald-400";
                avgScoreText.className = "pr-2 text-xs uppercase tracking-wider text-emerald-900";
            } else if (avgScore >= 50) {
                avgScoreBar.className = "h-full rounded-full flex items-center justify-end bg-yellow-400";
                avgScoreText.className = "pr-2 text-xs uppercase tracking-wider text-yellow-900";
            } else {
                avgScoreBar.className = "h-full rounded-full flex items-center justify-end bg-red-400";
                avgScoreText.className = "pr-2 text-xs uppercase tracking-wider text-red-900";
            }
            document.getElementById("avgAppealBar").style.width = `${appealPct}%`;
            document.getElementById("avgMoodBar").style.width = `${moodPct}%`;
            document.getElementById("avgFriendBar").style.width = `${friendPct}%`;

            const appealIcon = document.getElementById("avgAppealIcon");
            const appealLabel = document.getElementById("avgAppealLabel");
            if (appealPct >= 50) {
                appealIcon.src = "/static/icon/sword.svg";
                appealLabel.textContent = "Gamers";
            } else {
                appealIcon.src = "/static/icon/earth.svg";
                appealLabel.textContent = "Everyone";
            }

            const moodIcon = document.getElementById("avgMoodIcon");
            const moodLabel = document.getElementById("avgMoodLabel");
            if (moodPct >= 50) {
                moodIcon.src = "/static/icon/gamepad.svg";
                moodLabel.textContent = "Hardcore";
            } else {
                moodIcon.src = "/static/icon/house.svg";
                moodLabel.textContent = "Casual";
            }

            const friendIcon = document.getElementById("avgFriendIcon");
            const friendLabel = document.getElementById("avgFriendLabel");
            if (friendPct >= 50) {
                friendIcon.src = "/static/icon/users.svg";
                friendLabel.textContent = "With friends";
            } else {
                friendIcon.src = "/static/icon/user.svg";
                friendLabel.textContent = "Solo";
            }
            // Show all sections
            document.getElementById("recommendationStatsSection").style.display = "block";
            document.getElementById("timePlayedStatsSection").style.display = "block";
            document.getElementById("favoritesStatsSection").style.display = "block";
        } catch (err) {
            summary.textContent = "Unable to load community data.";
        }
    }

    async function loadPlaytimeStats() {
        if (!currentGameId) return;
        try {
            const response = await fetch(`/time_played/stats?game_id=${currentGameId}`);
            const data = await response.json();
            if (!data || !data.total_players) {
                document.getElementById("totalPlayersText").textContent = "-";
                document.getElementById("totalTimeText").textContent = "-";
                document.getElementById("avgTimePerPlayerText").textContent = "-";
                return;
            }

            function formatMinutes(minutes) {
                minutes = parseInt(minutes) || 0;
                const years = Math.floor(minutes / (365 * 24 * 60));
                let remaining = minutes % (365 * 24 * 60);
                const days = Math.floor(remaining / (24 * 60));
                remaining = remaining % (24 * 60);
                const hours = Math.floor(remaining / 60);
                const mins = remaining % 60;
                const parts = [];
                if (years > 0) parts.push(`${years}y`);
                if (days > 0) parts.push(`${days}d`);
                if (hours > 0) parts.push(`${hours}h`);
                if (mins > 0 || parts.length === 0) parts.push(`${mins}m`);
                return parts.join(" ");
            }

            document.getElementById("totalPlayersText").textContent = data.total_players;
            document.getElementById("totalTimeText").textContent = formatMinutes(data.total_minutes);
            document.getElementById("avgTimePerPlayerText").textContent = formatMinutes(data.avg_minutes_per_player);

            // Show all sections
            document.getElementById("recommendationStatsSection").style.display = "block";
            document.getElementById("timePlayedStatsSection").style.display = "block";
            document.getElementById("favoritesStatsSection").style.display = "block";
        } catch (err) {
            document.getElementById("totalPlayersText").textContent = "-";
            document.getElementById("totalTimeText").textContent = "-";
            document.getElementById("avgTimePerPlayerText").textContent = "-";
        }
    }

    function formatGenres(raw) {
        if (!raw) return "-";
        return raw.split(",").map((g) => g.trim().toUpperCase()).filter(Boolean).join(" | ") || "-";
    }

    const VT_COVER_NAME = "vt-details-cover";
    const VT_TITLE_NAME = "vt-details-title";
    const VT_PANEL_NAME = "vt-details-panel";

    function claimViewTransitionName(el, name) {
        if (!el) return null;
        const previous = el.style.getPropertyValue("view-transition-name");
        const priority = el.style.getPropertyPriority("view-transition-name");
        el.style.setProperty("view-transition-name", name);
        return () => {
            if (previous) {
                el.style.setProperty("view-transition-name", previous, priority);
            } else {
                el.style.removeProperty("view-transition-name");
            }
        };
    }

    function findSourceElements(trigger, title) {
        if (!trigger) return { cover: null, title: null };
        const scope = trigger.querySelector("img")
            ? trigger
            : trigger.closest(".theme-card, .home-game-card") || trigger.parentElement;
        if (!scope) return { cover: null, title: null };

        const cover = scope.querySelector('img[alt$=" Cover"]') || scope.querySelector("img[data-fallback]");
        let titleEl = null;
        if (title) {
            const candidates = Array.from(scope.querySelectorAll("h1, h2, h3, h4, h5, h6, p, span")).filter(
                (el) => el.children.length === 0 && el.textContent.trim() === title.trim() && el.getClientRects().length > 0
            );
            candidates.sort((a, b) => {
                const headingRank = (el) => (el.matches("h1, h2, h3, h4, h5, h6") ? 0 : 1);
                return headingRank(a) - headingRank(b) || a.textContent.length - b.textContent.length;
            });
            titleEl = candidates[0] || null;
        }
        return { cover, title: titleEl };
    }

    function renderModal(data, animate = true) {
        const synopsisText = (data.synopsis || "").trim();
        const hasSynopsis = Boolean(synopsisText);
        synopsisEl.textContent = synopsisText;
        currentGameId = data.gameId || "";
        currentSource = data.source || "recommendations";
        currentFavoriteCount =
            data.favoriteCount !== undefined &&
            data.favoriteCount !== null &&
            data.favoriteCount !== ""
                ? parseInt(data.favoriteCount)
                : null;

        coverEl.dataset.tried = "";
        coverEl.dataset.fallback = data.coverFallback || "";
        coverEl.src = data.coverUrl || "";
        const hasCover = Boolean(data.coverUrl);
        coverEl.style.display = hasCover ? "block" : "none";
        coverBackdropEl.style.backgroundImage = hasCover ? `url('${data.coverUrl}')` : "";
        headerContentEl.classList.toggle("sm:ml-[200px]", hasCover);
        titleDetailEl.textContent = data.title || "";
        gameIdDetailEl.textContent = data.gameId || "-";
        if (data.releaseYear) {
            releaseEl.textContent = data.releaseYear;
            releaseWrapEl.classList.remove("hidden");
        } else {
            releaseWrapEl.classList.add("hidden");
        }

        const hasFullRating = Boolean(data.ratingType && data.ratingValue);
        if (hasFullRating) {
            const ratingText = `${data.ratingType}-${data.ratingValue}`;
            ratingImgEl.src = `/static/ratings/${ratingText}.jpg`;
            ratingWrapEl.classList.remove("hidden");
            ratingWrapEl.classList.add("flex");
        } else {
            ratingImgEl.src = "";
            ratingWrapEl.classList.add("hidden");
            ratingWrapEl.classList.remove("flex");
        }

        const genreText = formatGenres(data.genre);
        const hasGenre = genreText !== "-";
        if (hasGenre) {
            genreTagEl.textContent = genreText;
            genreTagEl.style.display = "inline-block";
        } else {
            genreTagEl.style.display = "none";
        }

        const hasPublisher = Boolean(data.publisher);
        if (hasPublisher) {
            publisherTextEl.textContent = data.publisher;
            publisherTagEl.href = `/search?search=${encodeURIComponent(data.publisher)}&type=publisher`;
            publisherTagEl.style.display = "inline-flex";
        } else {
            publisherTagEl.style.display = "none";
        }

        const hasDeveloper = Boolean(data.developer);
        if (hasDeveloper) {
            developerTextEl.textContent = data.developer;
            developerTagEl.href = `/search?search=${encodeURIComponent(data.developer)}&type=developer`;
            developerTagEl.style.display = "inline-flex";
        } else {
            developerTagEl.style.display = "none";
        }
        chipRowEl.style.display = (hasGenre || hasPublisher || hasDeveloper) ? "flex" : "none";

        // Handle input controls in header
        if (data.inputControls) {
            try {
                const controls = typeof data.inputControls === "string" ? JSON.parse(data.inputControls) : data.inputControls;
                if (Array.isArray(controls) && controls.length > 0) {
                    // Clear previous content
                    inputControlsText.innerHTML = "";

                    controls.forEach(c => {
                        const type = (c.type || "Unknown").toLowerCase().replace(/\s+/g, "_");
                        const required = c.required ? "Required" : "Optional";

                        const img = document.createElement("img");
                        img.src = `/static/img/controller/${type}.svg`;
                        img.alt = `${c.type} (${required})`;
                        img.title = `${c.type} (${required})`;
                        img.className = "h-12 w-auto object-contain brightness-[10000000%]";

                        inputControlsText.appendChild(img);
                    });

                    inputControlsWrapEl.classList.remove("hidden");
                } else {
                    inputControlsWrapEl.classList.add("hidden");
                }
            } catch (e) {
                console.error("Error parsing input controls:", e);
                inputControlsWrapEl.classList.add("hidden");
            }
        } else {
            inputControlsWrapEl.classList.add("hidden");
        }

        if (hasSynopsis) {
            rightColumnEl.insertBefore(inputControlsWrapEl, synopsisSectionEl);
            rightColumnEl.classList.remove("hidden");
            synopsisSectionEl.classList.remove("hidden");
        } else {
            leftColumnEl.appendChild(inputControlsWrapEl);
            rightColumnEl.classList.add("hidden");
            synopsisSectionEl.classList.add("hidden");
        }

        // Handle WiFi and input players support in header
        const inputPlayersWrapEl = document.getElementById("modalInputPlayersWrap");
        const wifiPlayersWrapEl = document.getElementById("modalWifiPlayersWrap");
        const inputPlayersEl = document.getElementById("modalInputPlayers");
        const wifiEl = document.getElementById("modalWifi");

        const inputPlayersCount = parseInt(data.inputPlayers);
        const wifiPlayersCount = parseInt(data.wifiPlayers);

        if (inputPlayersCount > 0) {
            inputPlayersEl.textContent = `${inputPlayersCount} ${inputPlayersCount === 1 ? "Player" : "Players"}`;
            inputPlayersWrapEl.classList.remove("hidden");
            inputPlayersWrapEl.classList.add("flex");
        } else {
            inputPlayersWrapEl.classList.add("hidden");
            inputPlayersWrapEl.classList.remove("flex");
        }
        if (wifiPlayersCount > 0) {
            wifiEl.textContent = `${wifiPlayersCount} ${wifiPlayersCount === 1 ? "WFC Player" : "WFC Players"}`;
            wifiPlayersWrapEl.classList.remove("hidden");
            wifiPlayersWrapEl.classList.add("flex");
        } else {
            wifiPlayersWrapEl.classList.add("hidden");
            wifiPlayersWrapEl.classList.remove("flex");
        }

        if (closeTimer) {
            clearTimeout(closeTimer);
            closeTimer = null;
        }
        if (animate) {
            if (panelEl) {
                panelEl.classList.remove("animate-slideDown");
                panelEl.classList.add("animate-slideUp");
            }
            if (overlayEl) {
                overlayEl.classList.remove("animate-opaqueOut");
                overlayEl.classList.add("animate-opaque");
            }
        } else {
            if (panelEl) panelEl.classList.remove("animate-slideDown", "animate-slideUp");
            if (overlayEl) overlayEl.classList.remove("animate-opaqueOut", "animate-opaque");
        }
        modal.classList.remove("hidden");
        modal.classList.add("flex");
        lockPageScroll();
        loadAverages();
    }

    function openModal(data, trigger) {
        const reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
        if (!trigger || reduceMotion || typeof document.startViewTransition !== "function") {
            renderModal(data);
            return;
        }

        const source = findSourceElements(trigger, data.title || "");
        const coverVisible =
            Boolean(source.cover) &&
            Boolean(data.coverUrl) &&
            getComputedStyle(source.cover).display !== "none" &&
            source.cover.getClientRects().length > 0;
        const restores = [];
        const clones = [];
        const keepNamed = new Set([source.cover, source.title, coverEl, titleDetailEl, panelEl].filter(Boolean));

        document.querySelectorAll('[style*="view-transition-name"]').forEach((el) => {
            if (keepNamed.has(el)) return;
            const value = el.style.getPropertyValue("view-transition-name");
            if (!value) return;
            const priority = el.style.getPropertyPriority("view-transition-name");
            el.style.removeProperty("view-transition-name");
            restores.push(() => el.style.setProperty("view-transition-name", value, priority));
        });

        const rename = (el, name) => {
            if (!el) return;
            const restore = claimViewTransitionName(el, name);
            if (restore) restores.push(restore);
        };
        rename(coverVisible ? source.cover : null, VT_COVER_NAME);
        rename(source.title, VT_TITLE_NAME);

        const createClone = (el, name) => {
            const rect = el.getBoundingClientRect();
            const clone = el.cloneNode(true);
            clone.removeAttribute("id");
            clone.classList.add("vt-clone");
            clone.style.viewTransitionName = name;
            clone.style.left = `${rect.left}px`;
            clone.style.top = `${rect.top}px`;
            clone.style.width = `${rect.width}px`;
            clone.style.height = `${rect.height}px`;
            modal.appendChild(clone);
            clones.push(clone);
        };

        document.documentElement.classList.add("details-modal-vt");
        const transition = document.startViewTransition(() => {
            source.cover?.style.removeProperty("view-transition-name");
            source.title?.style.removeProperty("view-transition-name");
            renderModal(data, false);
            if (coverVisible) {
                createClone(coverEl, VT_COVER_NAME);
                coverEl.style.visibility = "hidden";
            }
            if (source.title) {
                createClone(titleDetailEl, VT_TITLE_NAME);
                titleDetailEl.style.visibility = "hidden";
            }
            rename(panelEl, VT_PANEL_NAME);
        });

        transition.ready.then(() => {
            try {
                document.documentElement.animate(
                    [{ translate: "0 100%" }, { translate: "0 0" }],
                    {
                        duration: 280,
                        easing: "cubic-bezier(0.22, 1, 0.36, 1)",
                        pseudoElement: `::view-transition-group(${VT_PANEL_NAME})`,
                    }
                );
            } catch (error) {
                // Pseudo-element animations are optional; the transition still works without them.
            }
        });

        transition.finished.finally(() => {
            clones.forEach((clone) => clone.remove());
            restores.forEach((restore) => restore());
            panelEl.style.removeProperty("view-transition-name");
            coverEl.style.removeProperty("visibility");
            titleDetailEl.style.removeProperty("visibility");
            document.documentElement.classList.remove("details-modal-vt");
        });
    }

    function closeModal() {
        if (closeTimer || modal.classList.contains("hidden")) return;
        const reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
        if (!reduceMotion) {
            if (panelEl) {
                panelEl.classList.remove("animate-slideUp");
                panelEl.classList.add("animate-slideDown");
            }
            if (overlayEl) {
                overlayEl.classList.remove("animate-opaque");
                overlayEl.classList.add("animate-opaqueOut");
            }
        }
        const duration = reduceMotion ? 0 : 250;
        closeTimer = setTimeout(() => {
            modal.classList.add("hidden");
            modal.classList.remove("flex");
            unlockPageScroll();
            if (panelEl) panelEl.classList.remove("animate-slideDown");
            if (overlayEl) overlayEl.classList.remove("animate-opaqueOut");
            closeTimer = null;
        }, duration);
    }

    document.querySelectorAll("[data-modal-open]").forEach((button) => {
        button.addEventListener("click", () => {
            openModal({
                title: button.dataset.title,
                gameId: button.dataset.gameId,
                releaseYear: button.dataset.releaseYear,
                releaseMonth: button.dataset.releaseMonth,
                releaseDay: button.dataset.releaseDay,
                genre: button.dataset.genre,
                developer: button.dataset.developer,
                publisher: button.dataset.publisher,
                ratingType: button.dataset.ratingType,
                ratingValue: button.dataset.ratingValue,
                synopsis: button.dataset.synopsis,
                coverUrl: button.dataset.coverUrl,
                coverFallback: button.dataset.coverFallback,
                favoriteCount: button.dataset.favoriteCount,
                inputControls: button.dataset.inputControls,
                inputPlayers: button.dataset.inputPlayers,
                wifiPlayers: button.dataset.wifiPlayers,
                source: button.dataset.source || "recommendations"
            }, button);
        });
    });

    document.querySelectorAll("[data-modal-close]").forEach((el) => {
        el.addEventListener("click", closeModal);
    });

    document.addEventListener("keydown", (event) => {
        if (event.key === "Escape" && !modal.classList.contains("hidden")) {
            closeModal();
        }
    });

    document.getElementById("avgGender").addEventListener("change", loadAverages);
    document.getElementById("avgAgeMin").addEventListener("input", loadAverages);
    document.getElementById("avgAgeMax").addEventListener("input", loadAverages);
})();
