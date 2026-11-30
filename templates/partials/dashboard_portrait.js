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
                    const state = _blockState(id);
                    if (!editor || !status) return;
                    if (state.draftPending) {
                        status.textContent = 'Review draft — edit if needed, then Save';
                    } else if (editor.value !== state.committed) {
                        status.textContent = 'Unsaved edits';
                    } else {
                        status.textContent = state.committed.trim() ? 'Saved' : '';
                    }
                    if (saveBtn) {
                        const dirty = Boolean(editor.value.trim()) && editor.value !== state.committed;
                        saveBtn.disabled = !dirty;
                    }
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

            async function _bootstrapBlockAction(btnEl, action) {
                const blockId = _blockIdFromButton(btnEl);
                const editor = _blockEditor(blockId);
                const status = _blockStatus(blockId);
                const diffWrap = _blockDiffWrap(blockId);
                const diff = _blockDiff(blockId);
                if (!editor || !blockId) return;
                const state = _blockState(blockId);
                if (
                    action !== 'save'
                    && editor.value !== state.committed
                    && !state.draftPending
                    && !window.confirm('Replace unsaved edits with a new generated draft?')
                ) {
                    return;
                }
                btnEl.disabled = true;
                if (status) status.textContent = action === 'save' ? 'Saving…' : 'Generating…';
                let actionFailed = false;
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
                        throw new Error(data.error || 'busy: update/generate already in progress');
                    }
                    if (!response.ok || !data.ok) {
                        throw new Error(data.error || `${action} failed`);
                    }
                    if (action === 'save') {
                        const accepted = Boolean(state.draftPending);
                        state.committed = data.text || editor.value;
                        state.draftPending = false;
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
                        editor.value = draft;
                        // Accept-ready only when a real draft arrived (ADR-0008:
                        // insufficient/skip must not set draftPending on empty).
                        state.draftPending = Boolean(draft.trim());
                        if (!state.draftPending && status) {
                            status.textContent = data.error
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
                    if (status) status.textContent = err.message;
                    alert(`Failed to ${action} ${blockId}: ${err.message}`);
                } finally {
                    btnEl.disabled = false;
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
