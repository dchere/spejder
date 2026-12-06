            function _positionTileSaveBaseline(inputEl) {
                if (!inputEl.hasAttribute('data-save-baseline')) {
                    inputEl.setAttribute('data-save-baseline', inputEl.value || '');
                }
                return inputEl.getAttribute('data-save-baseline') || '';
            }

            function _positionTileFieldDirty(inputEl) {
                const value = inputEl ? inputEl.value : '';
                const baseline = inputEl ? _positionTileSaveBaseline(inputEl) : '';
                return Boolean(value.trim()) && value !== baseline;
            }

            function updatePositionTileSaveStatus(cardOrInput) {
                const root = cardOrInput && cardOrInput.classList && cardOrInput.classList.contains('card')
                    ? cardOrInput
                    : (cardOrInput && cardOrInput.closest ? cardOrInput.closest('.card') : null);
                const cards = root
                    ? [root]
                    : Array.from(document.querySelectorAll('article.card'));
                cards.forEach((card) => {
                    const coverInput = card.querySelector('.cover-letter-text');
                    const coverBtn = card.querySelector('.cover-letter-btn');
                    if (coverInput && coverBtn) {
                        // Keep Save disabled while that button's POST is in flight (no mid-flight re-enable).
                        coverBtn.disabled = coverBtn.dataset.saveInFlight === '1'
                            || !_positionTileFieldDirty(coverInput);
                    }
                    const rawInput = card.querySelector('.raw-append-input');
                    const rawBtn = card.querySelector('.raw-append-btn');
                    if (rawInput && rawBtn) {
                        rawBtn.disabled = rawBtn.dataset.saveInFlight === '1'
                            || !_positionTileFieldDirty(rawInput);
                    }
                });
            }

            document.addEventListener('input', (event) => {
                const target = event.target;
                if (!target || !target.classList) return;
                if (
                    target.classList.contains('cover-letter-text')
                    || target.classList.contains('raw-append-input')
                ) {
                    updatePositionTileSaveStatus(target);
                }
            });

            async function appendAppliedRawText(jobId, btnEl) {
                const card = btnEl.closest('.card');
                const statusEl = card ? card.querySelector('.feedback-status') : null;
                const inputEl = card ? card.querySelector('.raw-append-input') : null;
                const text = inputEl ? inputEl.value : '';
                if (!_positionTileFieldDirty(inputEl)) {
                    if (statusEl) statusEl.textContent = 'Enter description text first';
                    updatePositionTileSaveStatus(card || btnEl);
                    return;
                }

                btnEl.dataset.saveInFlight = '1';
                btnEl.disabled = true;
                if (statusEl) statusEl.textContent = '';
                try {
                    const response = await fetch(apiUrl('/api/applied/raw-text'), {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ job_id: jobId, text })
                    });
                    const data = await response.json();
                    if (!response.ok || !data.ok) {
                        throw new Error(data.error || 'Request failed');
                    }
                    if (statusEl) statusEl.textContent = '';
                    // ADR-0005: baseline = saved text; Save stays disabled until next dirty edit.
                    if (inputEl) inputEl.setAttribute('data-save-baseline', text);
                } catch (err) {
                    if (statusEl) statusEl.textContent = `Error: ${err.message}`;
                } finally {
                    delete btnEl.dataset.saveInFlight;
                    updatePositionTileSaveStatus(card || btnEl);
                }
            }

            async function setCoverLetterRequested(jobId, requested, inputEl) {
                const card = inputEl.closest('.card');
                const statusEl = card ? card.querySelector('.feedback-status') : null;
                if (statusEl) statusEl.textContent = '';
                try {
                    const response = await fetch(apiUrl('/api/applied/cover-letter/request'), {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ job_id: jobId, requested })
                    });
                    const data = await response.json();
                    if (!response.ok || !data.ok) {
                        throw new Error(data.error || 'Request failed');
                    }
                    let inputBlock = card ? card.querySelector('.cover-letter-input') : null;
                    if (requested) {
                        if (!inputBlock && card) {
                            const section = card.querySelector('.cover-letter-section');
                            inputBlock = document.createElement('div');
                            inputBlock.className = 'applied-manual-input cover-letter-input';
                            inputBlock.innerHTML = '<textarea class="cover-letter-text" data-save-baseline="" placeholder="Paste cover letter here..."></textarea><div><button type="button" class="cover-letter-btn" onclick="saveCoverLetter(' + jobId + ', this)" disabled>Save</button></div>';
                            if (section) {
                                section.appendChild(inputBlock);
                            }
                        }
                    } else if (inputBlock) {
                        inputBlock.remove();
                    }
                    if (statusEl) statusEl.textContent = '';
                    updatePositionTileSaveStatus(card || inputEl);
                } catch (err) {
                    inputEl.checked = !requested;
                    if (statusEl) statusEl.textContent = `Error: ${err.message}. Start: python -m spejder.cli serve-gui`;
                }
            }

            async function saveCoverLetter(jobId, btnEl) {
                const card = btnEl.closest('.card');
                const statusEl = card ? card.querySelector('.feedback-status') : null;
                const inputEl = card ? card.querySelector('.cover-letter-text') : null;
                const text = inputEl ? inputEl.value : '';
                if (!_positionTileFieldDirty(inputEl)) {
                    if (statusEl) statusEl.textContent = 'Enter cover letter text first';
                    updatePositionTileSaveStatus(card || btnEl);
                    return;
                }

                btnEl.dataset.saveInFlight = '1';
                btnEl.disabled = true;
                if (statusEl) statusEl.textContent = '';
                try {
                    const response = await fetch(apiUrl('/api/applied/cover-letter'), {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ job_id: jobId, text })
                    });
                    const data = await response.json();
                    if (!response.ok || !data.ok) {
                        throw new Error(data.error || 'Request failed');
                    }
                    if (statusEl) statusEl.textContent = '';
                    // ADR-0005: baseline = saved text; do not re-enable Save (Portrait dirty/empty).
                    if (inputEl) inputEl.setAttribute('data-save-baseline', text);
                } catch (err) {
                    if (statusEl) statusEl.textContent = `Error: ${err.message}. Start: python -m spejder.cli serve-gui`;
                } finally {
                    delete btnEl.dataset.saveInFlight;
                    updatePositionTileSaveStatus(card || btnEl);
                }
            }
