(function () {
    let activeJobId = 0;
    const modal = document.getElementById('job-place-edit-modal');
    const inputEl = document.getElementById('job-place-edit-input');
    const listEl = document.getElementById('job-place-edit-name-list');
    const confirmBtn = document.getElementById('job-place-edit-confirm');
    const cancelBtn = document.getElementById('job-place-edit-cancel');

    function setModalOpen(open) {
        if (!modal) return;
        modal.classList.toggle('hidden', !open);
        modal.hidden = !open;
        modal.setAttribute('aria-hidden', open ? 'false' : 'true');
    }

    function renderMatches(matches) {
        if (!listEl) return;
        listEl.innerHTML = '';
        (matches || []).forEach((row) => {
            const display = String(row.display_name || '').trim();
            if (!display) return;
            const alias = String(row.matched_alias || '').trim();
            const item = document.createElement('li');
            item.className = 'job-place-edit-name-item';
            item.textContent = alias && alias.toLowerCase() !== display.toLowerCase()
                ? `${display} (${alias})`
                : display;
            item.addEventListener('click', () => {
                if (inputEl) inputEl.value = display;
                refreshMatches();
            });
            listEl.appendChild(item);
        });
    }

    async function refreshMatches() {
        const query = inputEl ? inputEl.value : '';
        try {
            const response = await fetch(apiUrl(`/api/place/matches?q=${encodeURIComponent(query)}`));
            const data = await response.json();
            if (!response.ok || !data.ok) {
                throw new Error(data.error || 'Request failed');
            }
            renderMatches(data.matches || []);
        } catch (err) {
            renderMatches([]);
        }
    }

    window.openJobPlaceEdit = function (jobId) {
        activeJobId = Number(jobId) || 0;
        if (!activeJobId || !inputEl) return;
        inputEl.value = '';
        setModalOpen(true);
        inputEl.focus();
        refreshMatches();
    };

    if (inputEl) {
        inputEl.addEventListener('input', () => {
            refreshMatches();
        });
    }
    if (cancelBtn) {
        cancelBtn.addEventListener('click', () => setModalOpen(false));
    }
    if (modal) {
        modal.querySelectorAll('[data-job-place-edit-dismiss]').forEach((el) => {
            el.addEventListener('click', () => setModalOpen(false));
        });
    }
    if (confirmBtn) {
        confirmBtn.addEventListener('click', async () => {
            const typed = inputEl ? inputEl.value.trim() : '';
            if (!activeJobId || !typed) return;
            confirmBtn.disabled = true;
            try {
                const response = await fetch(apiUrl('/api/job/place'), {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ job_id: activeJobId, place: typed })
                });
                const data = await response.json();
                if (!response.ok || !data.ok) {
                    throw new Error(data.error || 'Request failed');
                }
                setModalOpen(false);
                if (typeof waitForRebuildThenReload === 'function') {
                    await waitForRebuildThenReload();
                } else {
                    location.reload();
                }
            } catch (err) {
                alert(`Failed to edit place: ${err.message}`);
            } finally {
                confirmBtn.disabled = false;
            }
        });
    }
})();
