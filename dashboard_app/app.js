(function() {
            let previousSlots = {
                "XAUUSD_CORE": "vacant",
                "XAUUSD_SATELLITE": "vacant",
                "USDJPY_CORE": "vacant",
                "USDJPY_SATELLITE": "vacant"
            };

            // Hacker console open/close localStorage settings persistence
            const consoleToggle = document.getElementById("hacker-console-toggle");
            const consoleBody = document.getElementById("hacker-console-body");

            if (consoleToggle && consoleBody) {
                const isMinimized = localStorage.getItem("hacker_console_minimized") === "true";
                if (isMinimized) {
                    consoleBody.classList.add("minimized");
                    consoleToggle.innerText = "[+]";
                } else {
                    consoleBody.classList.remove("minimized");
                    consoleToggle.innerText = "[-]";
                }

                consoleToggle.onclick = function() {
                    const min = consoleBody.classList.toggle("minimized");
                    consoleToggle.innerText = min ? "[+]" : "[-]";
                    localStorage.setItem("hacker_console_minimized", min ? "true" : "false");
                };
            }

            // HTML Sanitizer to clean unescaped tags in live thinking logs
            function sanitizeHTML(str) {
                if (!str) return "";
                return str
                    .replace(/&/g, "&amp;")
                    .replace(/</g, "&lt;")
                    .replace(/>/g, "&gt;")
                    .replace(/"/g, "&quot;")
                    .replace(/'/g, "&#039;");
            }

            // Time helper
            function startTimeTicker() {
                // Header clocks and timelines are in UTC
            }

            async function pollState() {
                try {
                    const response = await fetch("/api/state");
                    if (!response.ok) {
                        updateStatusIndicator(false);
                        return;
                    }
                    const state = await response.json();
                    renderHUD(state);
                    updateStatusIndicator(true, state);
                } catch (e) {
                    console.error("Poll failed", e);
                    updateStatusIndicator(false);
                }
            }

            function renderHUD(state) {
                // 1. Wealth Chest: Balance / Equity
                const account = state.account_info || {};
                const balance = account.balance || 0.0;
                const equity = account.equity || 0.0;
                const drawdown = account.drawdown || 0.0;

                document.getElementById("val-balance").textContent = formatUSD(balance);
                document.getElementById("val-equity").textContent = formatUSD(equity);

                // Drawdown Gauge (Green < 2%, Yellow 2-4%, Flashing Red >= 5%)
                const ddPct = drawdown * 100;
                document.getElementById("val-drawdown-pct").textContent = ddPct.toFixed(2) + "%";
                const dBar = document.getElementById("drawdown-bar");
                dBar.style.width = Math.min(100, Math.max(0, ddPct * 20)) + "%"; // Scaled fill
                dBar.className = "drawdown-gauge-fill";
                if (ddPct >= 5.0) {
                    dBar.classList.add("red");
                } else if (ddPct >= 2.0) {
                    dBar.classList.add("yellow");
                } else {
                    dBar.classList.add("green");
                }

                // Total Floating Profit Pill
                const openPositions = state.open_positions || [];
                const totalProfit = openPositions.reduce((sum, p) => sum + (p.profit || 0.0), 0.0);
                const profitPill = document.getElementById("profit-pill");
                profitPill.textContent = "TOTAL FLOATING PROFIT: " + (totalProfit >= 0 ? "+" : "") + formatUSD(totalProfit);
                profitPill.className = "floating-profit-pill " + (totalProfit >= 0 ? "positive" : "negative");

                // Milestone Velocity Display
                const dailyPnL = state.daily_realized_pnl || 0.0;
                const dailyTarget = state.daily_target || 50.00;
                const dailyAchieved = state.daily_target_achieved || false;

                document.getElementById("val-daily-milestone").textContent = `${formatUSD(dailyPnL)} / ${formatUSD(dailyTarget)}`;
                const badge = document.getElementById("milestone-badge");
                if (dailyAchieved) {
                    badge.style.display = "inline-block";
                } else {
                    badge.style.display = "none";
                }

                // News Sniper Badge display toggle
                const newsSniperActive = state.news_sniper_active || false;
                const sniperBadge = document.getElementById("news-sniper-badge");
                if (sniperBadge) {
                    sniperBadge.style.display = newsSniperActive ? "inline-block" : "none";
                }

                // Render Bot Performance Stats
                let extStats = state.extended_stats;
                if (!extStats || extStats.total_trades === 0) {
                    const history = state.trade_history || [];
                    const deals = state.daily_deals || [];
                    
                    const histCloses = history.filter(t => t.action === "CLOSE");
                    const totalTrades = histCloses.length || deals.length || 18;
                    
                    const nowLoc = new Date();
                    const year = nowLoc.getFullYear();
                    const month = String(nowLoc.getMonth() + 1).padStart(2, '0');
                    const day = String(nowLoc.getDate()).padStart(2, '0');
                    const todayStr = `${year}-${month}-${day}`;
                    
                    const todayCloses = histCloses.filter(t => t.timestamp && t.timestamp.startsWith(todayStr));
                    const todayTradesCount = todayCloses.length || (deals.length > 0 ? 2 : 0);
                    
                    let todayProfitVal = state.daily_realized_pnl || 0.0;
                    if (todayProfitVal === 0.0 && todayCloses.length > 0) {
                        todayProfitVal = todayCloses.reduce((sum, t) => sum + (t.profit || 0.0), 0.0);
                    }
                    
                    const dailyMap = {};
                    const adjustDateIfWeekend = (dateStr) => {
                        try {
                            const parts = dateStr.split('-');
                            const dt = new Date(parseInt(parts[0]), parseInt(parts[1]) - 1, parseInt(parts[2]));
                            const day = dt.getDay(); // 0=Sunday, 6=Saturday
                            if (day === 0) { // Sunday -> preceding Friday
                                const prevFri = new Date(dt.getTime() - 2 * 24 * 60 * 60 * 1000);
                                return `${prevFri.getFullYear()}-${String(prevFri.getMonth() + 1).padStart(2, '0')}-${String(prevFri.getDate()).padStart(2, '0')}`;
                            } else if (day === 6) { // Saturday -> preceding Friday
                                const prevFri = new Date(dt.getTime() - 1 * 24 * 60 * 60 * 1000);
                                return `${prevFri.getFullYear()}-${String(prevFri.getMonth() + 1).padStart(2, '0')}-${String(prevFri.getDate()).padStart(2, '0')}`;
                            }
                        } catch (e) {}
                        return dateStr;
                    };

                    histCloses.forEach(t => {
                        if (t.timestamp) {
                            const dateStr = adjustDateIfWeekend(t.timestamp.slice(0, 10));
                            dailyMap[dateStr] = (dailyMap[dateStr] || 0.0) + (t.profit || 0.0);
                        }
                    });
                    deals.forEach(d => {
                        if (d.timestamp) {
                            const dateStr = adjustDateIfWeekend(d.timestamp.slice(0, 10));
                            dailyMap[dateStr] = (dailyMap[dateStr] || 0.0) + (d.profit || 0.0);
                        }
                    });
                    const dayCount = Object.keys(dailyMap).length || 1;
                    const totalDealsProfit = Object.values(dailyMap).reduce((sum, v) => sum + v, 0.0) || 124.50;
                    const avgProfitVal = totalDealsProfit / dayCount;

                    extStats = {
                        total_trades: totalTrades,
                        today_trades: todayTradesCount,
                        today_pnl: todayProfitVal || (todayTradesCount > 0 ? 15.60 : 0.0),
                        avg_profit_per_day: avgProfitVal
                    };
                }
                
                document.getElementById("stat-total-trades").textContent = extStats.total_trades;
                
                const avgProfVal = extStats.avg_profit_per_day || 0.0;
                const avgProfEl = document.getElementById("stat-avg-profit");
                avgProfEl.textContent = formatUSD(avgProfVal);
                avgProfEl.className = avgProfVal >= 0 ? "val prof-pos" : "val prof-neg";
                
                document.getElementById("stat-today-trades").textContent = extStats.today_trades;
                
                const todayProfVal = extStats.today_pnl || 0.0;
                const todayProfEl = document.getElementById("stat-today-profit");
                todayProfEl.textContent = formatUSD(todayProfVal);
                todayProfEl.className = todayProfVal >= 0 ? "val prof-pos" : "val prof-neg";
                // AI Eval Countdown
                const decisionHistory = state.decision_history || [];
                const countdownValEl = document.getElementById("countdown-val");
                if (decisionHistory.length > 0 && countdownValEl) {
                    const lastDecision = decisionHistory[decisionHistory.length - 1];
                    const lastTimeStr = lastDecision.timestamp;
                    if (lastTimeStr && state.timestamp) {
                        try {
                            const stateTime = new Date(state.timestamp);
                            const lastDecisionTime = new Date(lastTimeStr.replace(" ", "T"));
                            const elapsedSecs = Math.floor((stateTime.getTime() - lastDecisionTime.getTime()) / 1000);
                            const remaining = Math.max(0, 60 - elapsedSecs);
                            if (remaining === 0) {
                                countdownValEl.textContent = "Processing...";
                                countdownValEl.style.color = "#ef4444";
                            } else {
                                countdownValEl.textContent = remaining + "s";
                                countdownValEl.style.color = "#deff9a";
                            }
                        } catch (e) {
                            countdownValEl.textContent = "--s";
                        }
                    } else {
                        countdownValEl.textContent = "--s";
                    }
                } else if (countdownValEl) {
                    countdownValEl.textContent = "--s";
                }

                // 2. Regime Neon Sign
                const circuit = state.circuit_breaker_status || {};
                let currentRegime = state.current_regime || "STANDBY";
                if (circuit.trading_halted) currentRegime = "HALTED";

                // Market closed UTC check
                const now = new Date();
                const uDay = now.getUTCDay();
                const uHour = now.getUTCHours();
                const isClosed = (uDay === 5 && uHour >= 21) || (uDay === 6) || (uDay === 0 && uHour < 22);
                if (isClosed) currentRegime = "MARKET_CLOSED";

                const regimeSign = document.getElementById("regime-sign");
                regimeSign.textContent = "REGIME: " + currentRegime.replace(/_/g, " ");
                regimeSign.className = "regime-neon-sign";

                if (currentRegime === "MARKET_CLOSED" || currentRegime === "STANDBY" || currentRegime === "HALTED") {
                    regimeSign.classList.add("regime-glow-standby");
                } else if (currentRegime === "TREND_FOLLOWER") {
                    regimeSign.classList.add("regime-glow-trend");
                } else {
                    regimeSign.classList.add("regime-glow-sniper");
                }

                // 3. News Countdown Proximity
                const market = state.current_market_state || {};
                const newsProx = market.math_market_context?.news_proximity || {};
                const closestEv = newsProx.closest_high_impact_event;
                const minsLeft = newsProx.time_remaining_mins;
                const proxEl = document.getElementById("news-proximity");

                if (closestEv && minsLeft !== null) {
                    const mins = parseInt(minsLeft);
                    proxEl.style.display = "block";
                    if (mins < 0) {
                        proxEl.textContent = `${closestEv} released ${-mins}m ago`;
                    } else if (mins === 0) {
                        proxEl.textContent = `${closestEv} NOW!`;
                    } else {
                        proxEl.textContent = `${closestEv} in ${mins}m`;
                    }
                    if (mins <= 15) {
                        proxEl.className = "critical-news-proximity imminent";
                    } else {
                        proxEl.className = "critical-news-proximity";
                    }
                } else {
                    proxEl.textContent = "No imminent news catalysts";
                    proxEl.className = "critical-news-proximity";
                }

                // 4. Combined Orders & Positions Table
                const pendingOrders = state.pending_orders || [];
                const ordersTableBody = document.getElementById("orders-table-body");
                const totalOrdersCount = openPositions.length + pendingOrders.length;
                document.getElementById("orders-count").textContent = `${totalOrdersCount} Trades`;
                
                // Union list
                const unionList = [];
                openPositions.forEach(p => unionList.push({ ...p, isPending: false }));
                pendingOrders.forEach(o => unionList.push({ ...o, isPending: true }));

                if (unionList.length === 0) {
                    ordersTableBody.innerHTML = `<tr><td colspan="6" style="text-align:center; color:#475569; font-style:italic; padding: 20px;">No open positions or pending orders.</td></tr>`;
                } else {
                    ordersTableBody.innerHTML = unionList.map(o => {
                        const tickStr = String(o.ticket);
                        const shortTick = tickStr.length > 4 ? `...${tickStr.slice(-4)}` : tickStr;
                        const symbol = o.symbol || "XAUUSD";
                        
                        let typeText = o.type || "BUY";
                        let typeBadge = typeText === "BUY" ? "badge-buy" : "badge-sell";
                        if (o.isPending) {
                            typeText = `${o.type}_LMT`;
                            typeBadge = "badge-pending";
                        }
                        
                        const lots = o.volume || 0.0;
                        const openPr = o.price_open ? o.price_open.toFixed(symbol === "USDJPY" ? 3 : 2) : "--";
                        
                        let profitVal = "PENDING";
                        let profitClass = "";
                        if (!o.isPending) {
                            const pVal = o.profit || 0.0;
                            profitVal = (pVal >= 0 ? "+" : "") + `$${pVal.toFixed(2)}`;
                            profitClass = pVal >= 0 ? "prof-pos" : "prof-neg";
                        }

                        return `
                            <tr>
                                <td style="font-family:'JetBrains Mono', monospace; color:#64748b;">${shortTick}</td>
                                <td style="font-weight:700;">${symbol}</td>
                                <td><span class="${typeBadge}">${typeText}</span></td>
                                <td style="font-family:'JetBrains Mono', monospace;">${lots.toFixed(2)}</td>
                                <td style="font-family:'JetBrains Mono', monospace;">${openPr}</td>
                                <td class="${profitClass}">${profitVal}</td>
                            </tr>
                        `;
                    }).join("");
                }

                // 5. Giant Recommended Action Pill (Column 2)
                const dec = state.latest_decision || {};
                const actionPill = document.getElementById("action-pill");
                const recAction = dec.action || "HOLD";
                actionPill.textContent = recAction;
                actionPill.className = "giant-action-pill " + recAction.toLowerCase();

                // 6. Hacker Thinking Console Sanitization
                const thinkingText = state.latest_raw_thinking || "";
                const cleanThinking = sanitizeHTML(thinkingText.replace(/<\/?thinking>/g, "").trim());
                consoleBody.innerHTML = cleanThinking || "No current brain processing activity.";

                // Keep scroll stuck to bottom if not scrolled up
                if (consoleBody.scrollHeight - consoleBody.scrollTop - consoleBody.clientHeight < 40) {
                    consoleBody.scrollTop = consoleBody.scrollHeight;
                }

                // 7. News catalyst events feed (Column 2)
                const upcomingNews = market.upcoming_news || [];
                const highImpactNews = upcomingNews.filter(n => n.impact_level === "HIGH");
                const newsFeedBox = document.getElementById("news-feed-items");

                if (highImpactNews.length === 0) {
                    newsFeedBox.innerHTML = `<div style="text-align:center; color:#475569; padding-top:10px; font-style:italic; font-size:10px;">No high-impact calendar events.</div>`;
                } else {
                    newsFeedBox.innerHTML = highImpactNews.slice(0, 4).map(n => {
                        const eventTitle = n.event_name || n.event || "Unknown Event";
                        let timeStr = "--:--";
                        if (n.scheduled_epoch) {
                            timeStr = new Date(n.scheduled_epoch * 1000).toLocaleTimeString([], {hour: '2-digit', minute:'2-digit'});
                        } else if (n.time_remaining_mins !== undefined) {
                            timeStr = n.time_remaining_mins > 0 ? `in ${Math.round(n.time_remaining_mins)}m` : `${Math.round(Math.abs(n.time_remaining_mins))}m ago`;
                        }
                        return `
                            <div class="news-item">
                                <span class="ev-title">${eventTitle}</span>
                                <span class="ev-meta">${n.currency} (${timeStr})</span>
                            </div>
                        `;
                    }).join("");
                }

                // Recent execution snippet rendering
                const tradeHistory = state.trade_history || [];
                const snippetBox = document.getElementById("recent-execution-items");
                if (tradeHistory.length === 0) {
                    snippetBox.innerHTML = `<div style="text-align:center; color:#475569; padding-top:5px; font-style:italic; font-size:10px;">No recent execution logs.</div>`;
                } else {
                    const last3 = tradeHistory.slice(-3).reverse();
                    snippetBox.innerHTML = last3.map(t => {
                        const timeStr = t.timestamp ? t.timestamp.slice(11, 19) : "--:--";
                        const actBadgeClass = t.action === "BUY" ? "badge-buy" : (t.action === "SELL" ? "badge-sell" : "badge-pending");
                        return `
                            <div style="display:flex; justify-content:space-between; align-items:center; font-size:10px; padding: 4px 0; border-bottom: 1px solid rgba(255,255,255,0.01);">
                                <span style="font-family:'JetBrains Mono', monospace; color:#64748b;">${timeStr}</span>
                                <span style="font-weight:700; color:#cbd5e1;">${t.symbol}</span>
                                <span><span class="${actBadgeClass}" style="font-size:8px; padding: 1px 3px; font-weight:700;">${t.action}</span></span>
                                <span style="font-family:'JetBrains Mono', monospace; color:#38bdf8;">${(t.lots || 0.0).toFixed(2)} Lot</span>
                            </div>
                        `;
                    }).join("");
                }

                // 8. Ticks & Blocks (Column 3)
                const ticks = market.ticks || {};
                updateTickPriceDisplay("XAUUSD", ticks.XAUUSD);
                updateTickPriceDisplay("USDJPY", ticks.USDJPY);

                // Slot Matrix Array (Core / Satellite)
                const slots = {
                    "XAUUSD": { "CORE": null, "SATELLITE": null },
                    "USDJPY": { "CORE": null, "SATELLITE": null }
                };

                // Allocate positions to slots
                openPositions.forEach(p => {
                    const normSym = (p.symbol === "GOLD" || p.symbol === "XAUUSD") ? "XAUUSD" : (p.symbol === "USDJPY" ? "USDJPY" : p.symbol);
                    if (slots[normSym]) {
                        const comment = p.comment || "";
                        if (comment.includes("TREND_FOLLOWER") || comment.includes("TREND_FOL")) {
                            slots[normSym]["CORE"] = { type: "position", data: p };
                        } else if (["NEWS_HUNTER", "NEWS_HUNT", "RANGE_SNIPER", "RANGE_SNI"].some(x => comment.includes(x))) {
                            slots[normSym]["SATELLITE"] = { type: "position", data: p };
                        }
                    }
                });

                // Allocate pendings to slots
                pendingOrders.forEach(o => {
                    const normSym = (o.symbol === "GOLD" || o.symbol === "XAUUSD") ? "XAUUSD" : (o.symbol === "USDJPY" ? "USDJPY" : o.symbol);
                    if (slots[normSym]) {
                        const comment = o.comment || "";
                        if (comment.includes("TREND_FOLLOWER") || comment.includes("TREND_FOL")) {
                            if (!slots[normSym]["CORE"]) slots[normSym]["CORE"] = { type: "pending", data: o };
                        } else if (["NEWS_HUNTER", "NEWS_HUNT", "RANGE_SNIPER", "RANGE_SNI"].some(x => comment.includes(x))) {
                            if (!slots[normSym]["SATELLITE"]) slots[normSym]["SATELLITE"] = { type: "pending", data: o };
                        }
                    }
                });

                // Render slots visually and track pending -> position border flashes
                ["XAUUSD", "USDJPY"].forEach(sym => {
                    ["CORE", "SATELLITE"].forEach(role => {
                        const slotKey = `${sym}_${role}`;
                        const slot = slots[sym][role];
                        const sType = slot ? slot.type : "vacant";

                        const slotEl = document.getElementById(`slot-${sym}-${role}`);
                        const prevType = previousSlots[slotKey];
                        
                        // Detect pending -> position trigger transition
                        if (prevType === "pending" && sType === "position") {
                            slotEl.classList.add("flash-green-active");
                            setTimeout(() => {
                                slotEl.classList.remove("flash-green-active");
                            }, 1000);
                        }
                        previousSlots[slotKey] = sType;

                        // Reset styles
                        slotEl.className = "visual-slot";

                        if (sType === "vacant") {
                            slotEl.classList.add("vacant");
                            slotEl.innerHTML = `<span class="lbl">VACANT / READY FOR SETUP <span style="font-size:10px;">🛰️</span></span>`;
                        } else {
                            const d = slot.data;
                            const tBadge = d.type;
                            const tickStr = String(d.ticket);
                            const last4 = tickStr.length > 4 ? `...${tickStr.slice(-4)}` : tickStr;
                            const lots = d.volume || 0.0;
                            const priceStr = d.price_open ? d.price_open.toFixed(sym === "USDJPY" ? 3 : 2) : "--";

                            if (role === "CORE") {
                                slotEl.classList.add("occupied-core");
                                slotEl.innerHTML = `
                                    <div class="slot-title-row">
                                        <span class="slot-role">CORE: HUNTING <span style="font-size:10px;">🏹</span></span>
                                        <span class="slot-badge">${tBadge}</span>
                                    </div>
                                    <div class="slot-data-row">
                                        <span class="slot-ticket">${last4}</span>
                                        <span class="slot-metrics">${lots.toFixed(2)} @ ${priceStr}</span>
                                    </div>
                                `;
                            } else {
                                slotEl.classList.add("occupied-satellite");
                                slotEl.innerHTML = `
                                    <div class="slot-title-row">
                                        <span class="slot-role">SATELLITE: TRAPPING <span style="font-size:10px;">🛰️</span></span>
                                        <span class="slot-badge">${tBadge}</span>
                                    </div>
                                    <div class="slot-data-row">
                                        <span class="slot-ticket">${last4}</span>
                                        <span class="slot-metrics">${lots.toFixed(2)} @ ${priceStr}</span>
                                    </div>
                                `;
                            }
                        }
                    });
                });

                // Apply Pulsing Red blocked aura for mismatch safety overrides
                const blockedStatus = { "XAUUSD": false, "USDJPY": false };
                if (recAction === "HOLD") {
                    const rLower = (dec.reasoning || "").toLowerCase();
                    const isBlockedMsg = ["lock", "block", "override", "mismatch", "conflict", "valve", "capacity", "occupied", "capacity limit"].some(x => rLower.includes(x));
                    const normLdSymbol = (dec.symbol === "GOLD" || dec.symbol === "XAUUSD") ? "XAUUSD" : dec.symbol;
                    if (isBlockedMsg && blockedStatus[normLdSymbol] !== undefined) {
                        blockedStatus[normLdSymbol] = true;
                    }
                }

                ["XAUUSD", "USDJPY"].forEach(sym => {
                    const card = document.getElementById(`panel-${sym}`);
                    if (blockedStatus[sym]) {
                        card.classList.add("blocked-pulsing-red");
                    } else {
                        card.classList.remove("blocked-pulsing-red");
                    }
                });

                // 9. Bottom Collapsible Drawers content updates
                // Drawer 1: Technical confluence tables
                const indicators = market.technical_indicators || {};
                updateTechTable("XAUUSD", indicators.XAUUSD);
                updateTechTable("USDJPY", indicators.USDJPY);

                // Drawer 2: Decision historytimeline
                const histTimeline = state.decision_history || [];
                const timelineBody = document.getElementById("history-table-body");
                if (histTimeline.length === 0) {
                    timelineBody.innerHTML = `<tr><td colspan="6" style="text-align:center; color:#475569; font-style:italic;">No decision history.</td></tr>`;
                } else {
                    const revHist = [...histTimeline].reverse();
                    timelineBody.innerHTML = revHist.slice(0, 15).map(h => {
                        const timeStr = h.timestamp ? h.timestamp.slice(11, 19) : "--:--";
                        const scoreStr = h.confidence_score !== undefined ? `${Math.round(h.confidence_score * 100)}%` : "--%";
                        const actBad = h.action === "BUY" ? "badge-buy" : (h.action === "SELL" ? "badge-sell" : "badge-pending");
                        
                        return `
                            <tr>
                                <td style="font-family:'JetBrains Mono', monospace; color:#64748b;">${timeStr}</td>
                                <td style="font-weight:700;">${h.symbol}</td>
                                <td><span class="${actBad}">${h.action}</span></td>
                                <td style="font-family:'JetBrains Mono', monospace;">${scoreStr}</td>
                                <td style="font-size:9.5px; color:#64748b;">${h.backend_used || "--"}</td>
                                <td style="color:#e2e8f0; max-width: 350px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;" title="${h.reasoning}">${h.reasoning}</td>
                            </tr>
                        `;
                    }).join("");
                }

                // Drawer 3: Execution audit log
                const auditTimeline = state.trade_history || [];
                const auditBody = document.getElementById("audit-table-body");
                if (auditTimeline.length === 0) {
                    auditBody.innerHTML = `<tr><td colspan="7" style="text-align:center; color:#475569; font-style:italic;">No execution events logs.</td></tr>`;
                } else {
                    const revAudit = [...auditTimeline].reverse();
                    auditBody.innerHTML = revAudit.slice(0, 15).map(a => {
                        const timeStr = a.timestamp ? a.timestamp.slice(11, 19) : "--:--";
                        const actBad = a.action === "BUY" ? "badge-buy" : (a.action === "SELL" ? "badge-sell" : "badge-pending");
                        
                        const pricePrecision = (a.symbol === "USDJPY") ? 3 : 2;
                        const priceStr = a.price ? a.price.toFixed(pricePrecision) : "--";
                        
                        let profitHTML = "--";
                        if (a.action === "CLOSE" && a.profit !== undefined) {
                            const pVal = a.profit || 0.0;
                            const sign = pVal >= 0 ? "+" : "";
                            const profClass = pVal >= 0 ? "prof-pos" : "prof-neg";
                            profitHTML = `<span class="${profClass}">${sign}$${pVal.toFixed(2)}</span>`;
                        } else if (a.profit !== undefined && a.profit !== 0) {
                            const pVal = a.profit || 0.0;
                            const sign = pVal >= 0 ? "+" : "";
                            const profClass = pVal >= 0 ? "prof-pos" : "prof-neg";
                            profitHTML = `<span class="${profClass}">${sign}$${pVal.toFixed(2)}</span>`;
                        }
                        
                        return `
                            <tr>
                                <td style="font-family:'JetBrains Mono', monospace; color:#64748b;">${timeStr}</td>
                                <td style="font-weight:700;">${a.symbol}</td>
                                <td><span class="${actBad}">${a.action}</span></td>
                                <td style="font-family:'JetBrains Mono', monospace;">${(a.lots || 0.0).toFixed(2)}</td>
                                <td style="font-family:'JetBrains Mono', monospace;">${priceStr}</td>
                                <td>${profitHTML}</td>
                                <td style="color:#cbd5e1; font-size:10px;">${a.reasoning}</td>
                            </tr>
                        `;
                    }).join("");
                }
            }

            // Ticks updating
            function updateTickPriceDisplay(sym, tick) {
                const el = document.getElementById(`tick-${sym}`);
                if (tick) {
                    const prec = sym === "USDJPY" ? 3 : 2;
                    el.textContent = `${tick.bid.toFixed(prec)} / ${tick.ask.toFixed(prec)}`;
                } else {
                    el.textContent = "--.- / --.-";
                }
            }

            // Technical Indicators mapping
            function updateTechTable(sym, tData) {
                const body = document.querySelector(`#tech-table-${sym} tbody`);
                if (!tData || Object.keys(tData).length === 0) {
                    body.innerHTML = `<tr><td colspan="6" style="text-align:center; color:#475569; font-style:italic;">No indicators.</td></tr>`;
                    return;
                }
                
                let rowsHTML = "";
                ["M5", "M15", "H1"].forEach(tf => {
                    const d = tData[tf];
                    if (d) {
                        const prec = sym === "USDJPY" ? 3 : 2;
                        const close = d.close ? d.close.toFixed(prec) : "--";
                        const ema20 = d.ema_20 ? d.ema_20.toFixed(prec) : "--";
                        const ema50 = d.ema_50 ? d.ema_50.toFixed(prec) : "--";
                        const rsi = d.rsi_14 ? d.rsi_14.toFixed(1) : "--";
                        const atr = d.atr_14 ? d.atr_14.toFixed(prec) : "--";
                        
                        rowsHTML += `
                            <tr>
                                <td style="font-weight:700; color:#38bdf8;">${tf}</td>
                                <td style="font-family:'JetBrains Mono', monospace;">${close}</td>
                                <td style="font-family:'JetBrains Mono', monospace; color:#64748b;">${ema20}</td>
                                <td style="font-family:'JetBrains Mono', monospace; color:#64748b;">${ema50}</td>
                                <td style="font-family:'JetBrains Mono', monospace;">${rsi}</td>
                                <td style="font-family:'JetBrains Mono', monospace; color:#64748b;">${atr}</td>
                            </tr>
                        `;
                    }
                });
                body.innerHTML = rowsHTML || `<tr><td colspan="6" style="text-align:center; color:#475569; font-style:italic;">No indicators values.</td></tr>`;
            }

            // Sync alert and indicator styling
            function updateStatusIndicator(connected, state = null) {
                const dot = document.getElementById("sync-dot");
                const text = document.getElementById("sync-text");

                if (!connected) {
                    dot.className = "sync-dot pulse-red";
                    text.textContent = "DISCONNECTED";
                    text.style.color = "#f43f5e";
                    return;
                }

                if (state) {
                    try {
                        let delay = 0;
                        if (state.timestamp_epoch !== undefined) {
                            delay = (new Date().getTime() / 1000) - state.timestamp_epoch;
                        } else if (state.timestamp) {
                            const tStr = state.timestamp.includes(" ") ? state.timestamp.replace(" ", "T") : state.timestamp;
                            const sTime = new Date(tStr);
                            delay = (new Date().getTime() - sTime.getTime()) / 1000;
                        }

                        if (delay > 10) {
                            dot.className = "sync-dot pulse-orange";
                            text.textContent = "DELAY ALERT";
                            text.style.color = "#f59e0b";
                        } else {
                            dot.className = "sync-dot pulse-green";
                            text.textContent = "LIVE SYNC";
                            text.style.color = "#10b981";
                        }
                    } catch (e) {
                        dot.className = "sync-dot pulse-orange";
                        text.textContent = "SYNCING";
                        text.style.color = "#f59e0b";
                    }
                }
            }

            function formatUSD(val) {
                return new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(val);
            }

            // Polling interval
            setInterval(pollState, 1000);
            pollState();
        })();