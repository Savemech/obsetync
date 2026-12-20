// Resolve a callback generation using the accepted publication and an exact
// journal cut. A full scan can append the same bytes under a newer journal ID.
export function acceptedProbeGeneration(probes, scanRecords, epoch, throughId, entry) {
    if (!Array.isArray(probes) || !Array.isArray(scanRecords) || !entry || entry.action !== "upsert" ||
        typeof entry.hash !== "string" || !Number.isSafeInteger(throughId) || typeof epoch !== "string") return null;
    const eligible = probes.filter(probe => probe.epoch === epoch && Number.isSafeInteger(probe.id) && probe.id <= throughId);
    const latest = eligible.reduce((best, probe) => !best || probe.id > best.id ? probe : best, null);
    if (!latest || latest.hash !== entry.hash) return null;
    const direct = latest.id === throughId;
    const scanned = scanRecords.some(record => record.epoch === epoch && record.id === throughId &&
        record.hash === entry.hash && (record.action === "created" || record.action === "modified"));
    return direct || scanned ? latest : null;
}
