            function _blockCard(blockId) {
                return document.querySelector(`#panel-portrait article.portrait-card[data-block="${blockId}"]`);
            }

            function _blockEditor(blockId) {
                const card = _blockCard(blockId);
                return card ? card.querySelector('.block-editor') : null;
            }

            function _blockStatus(blockId) {
                const card = _blockCard(blockId);
                return card ? card.querySelector('.block-status') : null;
            }

            function _blockDiffWrap(blockId) {
                const card = _blockCard(blockId);
                return card ? card.querySelector('.block-diff-wrap') : null;
            }

            function _blockDiff(blockId) {
                const card = _blockCard(blockId);
                return card ? card.querySelector('.block-diff') : null;
            }

            function _blockIdFromButton(btnEl) {
                const card = btnEl.closest('article.portrait-card');
                return card ? (card.getAttribute('data-block') || '') : '';
            }

            function _blockState(blockId) {
                if (!bootstrapBlockState[blockId]) {
                    const editor = _blockEditor(blockId);
                    bootstrapBlockState[blockId] = {
                        committed: editor ? editor.value : '',
                        draftPending: false,
                        softNote: '',
                    };
                }
                return bootstrapBlockState[blockId];
            }

            function portraitHasUnsavedChanges() {
                const editors = document.querySelectorAll('#panel-portrait .block-editor');
                for (const editor of editors) {
                    const card = editor.closest('article.portrait-card');
                    const id = card ? (card.getAttribute('data-block') || '') : '';
                    const state = _blockState(id);
                    if (state.draftPending || editor.value !== state.committed) {
                        return true;
                    }
                }
                return false;
            }

            function updatePortraitStatus() {
                document.querySelectorAll('#panel-portrait article.portrait-card').forEach((card) => {
                    const id = card.getAttribute('data-block') || '';
                    const editor = card.querySelector('.block-editor');
                    const status = card.querySelector('.block-status');
                    const saveBtn = card.querySelector('.btn-block-save');
                    const discardBtn = card.querySelector('.btn-block-discard');
                    const state = _blockState(id);
                    if (!editor || !status) return;
                    if (state.draftPending) {
                        const soft_note = (state.softNote || '').trim();
                        const review = 'Review draft — edit if needed, then Save';
                        status.textContent = soft_note ? `${soft_note} ${review}` : review;
                    } else if ((state.softNote || '').trim()) {
                        // Prefer soft_note over dirty/"Unsaved edits" (ADR-0003 S5/S6:
                        // Generate insufficient empties body while committed may stay
                        // non-empty — status must stay canonical sorry, not dirty chrome).
                        status.textContent = state.softNote.trim();
                    } else if (editor.value !== state.committed) {
                        status.textContent = 'Unsaved edits';
                    } else {
                        status.textContent = state.committed.trim() ? 'Saved' : '';
                    }
                    // Discard enablement mirrors Save (ADR-0009).
                    const dirty = Boolean(editor.value.trim()) && editor.value !== state.committed;
                    if (saveBtn) saveBtn.disabled = !dirty;
                    if (discardBtn) discardBtn.disabled = !dirty;
                });
                if (portraitEditor) {
                    const state = _blockState('portrait');
                    portraitCommitted = state.committed;
                    portraitDraftPending = state.draftPending;
                }
            }

            async function refreshPortraitFromServer() {
                document.querySelectorAll('#panel-portrait article.portrait-card').forEach(async (card) => {
                    const id = card.getAttribute('data-block') || '';
                    const editor = card.querySelector('.block-editor');
                    const state = _blockState(id);
                    if (!editor || state.draftPending) return;
                    try {
                        const response = await fetch(
                            apiUrl(`/api/portrait/block?block_id=${encodeURIComponent(id)}`),
                            { cache: 'no-store' }
                        );
                        if (!response.ok) {
                            if (id === 'portrait') {
                                const legacy = await fetch(apiUrl('/api/portrait'), { cache: 'no-store' });
                                if (!legacy.ok) return;
                                const data = await legacy.json();
                                if (!data.ok) return;
                                state.committed = data.text || '';
                                editor.value = state.committed;
                                updatePortraitStatus();
                            }
                            return;
                        }
                        const data = await response.json();
                        if (!data.ok) return;
                        state.committed = data.text || '';
                        editor.value = state.committed;
                        updatePortraitStatus();
                    } catch (_err) {
                        // Static file:// report or server unavailable — keep embedded text.
                    }
                });
            }

            async function pollBootstrapProgressStatus(blockId, status, pollState) {
                // ADR-0010: learn phase/ETA only from server progress-status polls.
                if (!pollState || pollState.cancelled) return;
                try {
                    const response = await fetch(
                        apiUrl(`/api/portrait/progress-status?block_id=${encodeURIComponent(blockId)}`),
                        { cache: 'no-store' }
                    );
                    if (!response.ok || pollState.cancelled) return;
                    const data = await response.json();
                    if (pollState.cancelled) return;
                    const running = Boolean(data.in_progress || data.running);
                    if (running && status) {
                        status.textContent = data.message
                            || data.phase
                            || data.stage_message
                            || data.status_text
                            || 'Generating…';
                    }
                    if (running && !pollState.cancelled) {
                        pollState.timer = setTimeout(
                            () => pollBootstrapProgressStatus(blockId, status, pollState),
                            500
                        );
                    }
                } catch (_err) {
                    if (!pollState.cancelled) {
                        pollState.timer = setTimeout(
                            () => pollBootstrapProgressStatus(blockId, status, pollState),
                            1000
                        );
                    }
                }
            }

            function _stopBootstrapProgressPoll(pollState) {
                if (!pollState) return;
                pollState.cancelled = true;
                if (pollState.timer) {
                    clearTimeout(pollState.timer);
                    pollState.timer = null;
                }
            }

            async function _bootstrapBlockAction(btnEl, action) {
                const blockId = _blockIdFromButton(btnEl);
                const editor = _blockEditor(blockId);
                const status = _blockStatus(blockId);
                const diffWrap = _blockDiffWrap(blockId);
                const diff = _blockDiff(blockId);
                if (!editor || !blockId) return;
                const state = _blockState(blockId);
                const isPrepare = action !== 'save';
                // Competing Generate/Update: leave first run's shared phase chrome alone.
                // No alert — it would block the main thread and stall the first run's pollers;
                // aria-live status already shows the live phase.
                if (isPrepare && state.prepareInFlight) {
                    return;
                }
                if (
                    isPrepare
                    && editor.value !== state.committed
                    && !state.draftPending
                    && !window.confirm('Replace unsaved edits with a new generated draft?')
                ) {
                    return;
                }
                let actionFailed = false;
                let conflictBusy = false;
                const progressPoll = { cancelled: false, timer: null };
                if (isPrepare) {
                    state.prepareInFlight = true;
                    const card = _blockCard(blockId);
                    const updateBtn = card ? card.querySelector('.btn-block-update') : null;
                    // Remember Update gate so finally does not clear “Generate once first”.
                    state.updateEnabledBeforePrepare = Boolean(updateBtn && !updateBtn.disabled);
                    // Same-tab busy: both Generate and Update unavailable while prepare runs.
                    ['.btn-block-generate', '.btn-block-update'].forEach((sel) => {
                        const el = card ? card.querySelector(sel) : null;
                        if (el) el.disabled = true;
                    });
                    if (status) status.textContent = 'Generating…';
                    pollBootstrapProgressStatus(blockId, status, progressPoll);
                } else {
                    btnEl.disabled = true;
                    if (status) status.textContent = 'Saving…';
                }
                try {
                    const response = await fetch(apiUrl(`/api/portrait/${action}`), {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(
                            action === 'save'
                                ? {
                                    block_id: blockId,
                                    text: editor.value,
                                    accept: Boolean(state.draftPending),
                                }
                                : { block_id: blockId, mode: action }
                        ),
                    });
                    const data = await response.json();
                    if (response.status === 409) {
                        // Do not overwrite the first run's live phase in shared status.
                        conflictBusy = true;
                        throw new Error(data.error || 'busy: update/generate already in progress');
                    }
                    if (!response.ok || !data.ok) {
                        throw new Error(data.error || `${action} failed`);
                    }
                    _stopBootstrapProgressPoll(progressPoll);
                    if (action === 'save') {
                        const accepted = Boolean(state.draftPending);
                        state.committed = data.text || editor.value;
                        state.draftPending = false;
                        state.softNote = '';
                        if (diffWrap) diffWrap.classList.add('hidden');
                        if (diff) diff.innerHTML = '';
                        if (status) status.textContent = 'Saved';
                        // After Generate/Update accept, enable Update and clear gate hint (ADR-0009).
                        if (accepted || data.update_enabled) {
                            const card = _blockCard(blockId);
                            const updateBtn = card ? card.querySelector('.btn-block-update') : null;
                            if (updateBtn) {
                                updateBtn.disabled = false;
                                updateBtn.removeAttribute('title');
                                updateBtn.removeAttribute('aria-label');
                                updateBtn.removeAttribute('aria-description');
                                updateBtn.removeAttribute('aria-describedby');
                            }
                        }
                    } else {
                        const draft = data.draft || '';
                        const soft_note = (data.soft_note || '').trim();
                        state.softNote = soft_note;
                        editor.value = draft;
                        // Accept-ready only when a real draft arrived that differs from
                        // committed (ADR-0008 empty/skip; ADR-0003 Update keep-base
                        // insufficient is status-only — not accept-ready when unchanged).
                        state.draftPending = Boolean(draft.trim())
                            && draft !== state.committed;
                        if (!state.draftPending && status) {
                            // soft_note alone when prepare continued without an accept-ready draft
                            status.textContent = soft_note
                                || data.error
                                || 'Insufficient corpus — nothing to accept';
                        }
                        if (diff && diffWrap) {
                            if (state.draftPending) {
                                diff.innerHTML = data.diff_html || '';
                                diffWrap.classList.remove('hidden');
                            } else {
                                diff.innerHTML = '';
                                diffWrap.classList.add('hidden');
                            }
                        }
                    }
                    updatePortraitStatus();
                } catch (err) {
                    actionFailed = true;
                    _stopBootstrapProgressPoll(progressPoll);
                    // 409: keep existing phase chrome; no alert (would stall first-run pollers).
                    // Real failures still replace shared status and alert.
                    if (!conflictBusy && status) status.textContent = err.message;
                    if (!conflictBusy) {
                        alert(`Failed to ${action} ${blockId}: ${err.message}`);
                    }
                } finally {
                    _stopBootstrapProgressPoll(progressPoll);
                    if (isPrepare) {
                        state.prepareInFlight = false;
                        const card = _blockCard(blockId);
                        const generateBtn = card ? card.querySelector('.btn-block-generate') : null;
                        const updateBtn = card ? card.querySelector('.btn-block-update') : null;
                        if (generateBtn) generateBtn.disabled = false;
                        // Restore Update gate (“Generate once first”) when it was not enabled before.
                        if (updateBtn) {
                            updateBtn.disabled = !state.updateEnabledBeforePrepare;
                        }
                    } else {
                        btnEl.disabled = false;
                    }
                    // Keep catch error chrome in the shared status (ADR-0009).
                    if (!actionFailed) updatePortraitStatus();
                }
            }

            function bootstrapBlockUpdate(btnEl) {
                return _bootstrapBlockAction(btnEl, 'update');
            }

            function bootstrapBlockGenerate(btnEl) {
                return _bootstrapBlockAction(btnEl, 'generate');
            }

            function bootstrapBlockSave(btnEl) {
                return _bootstrapBlockAction(btnEl, 'save');
            }

            function bootstrapBlockDiscard(btnEl) {
                const blockId = _blockIdFromButton(btnEl);
                const editor = _blockEditor(blockId);
                if (!editor) return;
                if (!window.confirm('Discard unsaved changes on this block?')) {
                    return;
                }
                const state = _blockState(blockId);
                editor.value = state.committed || '';
                state.draftPending = false;
                state.softNote = '';
                const diffWrap = _blockDiffWrap(blockId);
                const diff = _blockDiff(blockId);
                if (diffWrap) diffWrap.classList.add('hidden');
                if (diff) diff.innerHTML = '';
                updatePortraitStatus();
            }

            async function bootstrapBlockCopy(btnEl) {
                const blockId = _blockIdFromButton(btnEl);
                const editor = _blockEditor(blockId);
                if (!editor) return;
                try {
                    await navigator.clipboard.writeText(editor.value || '');
                    const status = _blockStatus(blockId);
                    if (status) status.textContent = 'Copied';
                } catch (err) {
                    alert(`Failed to copy: ${err.message}`);
                }
            }

            async function regeneratePortrait(btnEl) {
                const card = _blockCard('portrait');
                const generateBtn = card ? card.querySelector('.btn-block-generate') : btnEl;
                return bootstrapBlockGenerate(generateBtn || btnEl);
            }

            async function savePortrait(btnEl) {
                const card = _blockCard('portrait');
                const saveBtn = card ? card.querySelector('.btn-block-save') : btnEl;
                return bootstrapBlockSave(saveBtn || btnEl);
            }
