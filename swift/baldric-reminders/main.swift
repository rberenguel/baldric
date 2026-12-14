import EventKit
import Foundation

// MARK: - JSON Output Models

struct AuthStatusOut: Codable {
    let status: String
    let granted: Bool
}

struct ListInfoOut: Codable {
    let id: String
    let title: String
    let source: String
    let allows_modifications: Bool
}

struct ListsOut: Codable {
    let lists: [ListInfoOut]
}

struct ReminderOut: Codable {
    let external_id: String
    let calendar_item_id: String
    let list: String
    let title: String
    let notes: String
    let is_completed: Bool
    let completion_date: String?
    let due_at: String?
    let priority: Int
    let last_modified_at: String?
    let creation_date: String?
}

struct ListRemindersOut: Codable {
    let lists_matched: [String]
    let reminders: [ReminderOut]
}

struct CompleteOut: Codable {
    let ok: Bool
    let external_id: String
    let title: String
    let is_completed: Bool
    let last_modified_at: String?
}

struct UpsertIn: Codable {
    let external_id: String?
    let title: String
    let notes: String?
    let due_at: String?
    let priority: Int?
    let alarm_at: String?
}

struct UpsertOut: Codable {
    let ok: Bool
    let external_id: String
    let title: String
    let list: String
    let is_completed: Bool
    let last_modified_at: String?
}

struct ErrorOut: Codable {
    let ok: Bool
    let error: String
}

// MARK: - Helpers

func isoFormatter() -> ISO8601DateFormatter {
    let fmt = ISO8601DateFormatter()
    fmt.formatOptions = [.withInternetDateTime]
    fmt.timeZone = TimeZone(secondsFromGMT: 0)
    return fmt
}

func formatDateISO(_ date: Date?) -> String? {
    guard let d = date else { return nil }
    return isoFormatter().string(from: d)
}

func formatDueComponents(_ comps: DateComponents?) -> String? {
    guard let c = comps, let y = c.year, let m = c.month, let d = c.day else {
        return nil
    }
    if c.hour == nil {
        return String(format: "%04d-%02d-%02d", y, m, d)
    }
    var cal = Calendar.current
    if let tz = c.timeZone {
        cal.timeZone = tz
    }
    if let dt = cal.date(from: c) {
        return isoFormatter().string(from: dt)
    }
    return String(format: "%04d-%02d-%02d", y, m, d)
}

func parseDueComponents(_ raw: String?) -> DateComponents? {
    guard let raw = raw?.trimmingCharacters(in: .whitespacesAndNewlines), !raw.isEmpty else {
        return nil
    }
    if raw.count == 10 {
        let parts = raw.split(separator: "-")
        if parts.count == 3,
           let y = Int(parts[0]), let m = Int(parts[1]), let d = Int(parts[2]) {
            var c = DateComponents()
            c.year = y
            c.month = m
            c.day = d
            return c
        }
    }
    let fmt = ISO8601DateFormatter()
    fmt.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
    let dt = fmt.date(from: raw) ?? isoFormatter().date(from: raw)
    guard let date = dt else { return nil }
    return Calendar.current.dateComponents([.year, .month, .day, .hour, .minute, .second, .timeZone], from: date)
}

func parseISO(_ raw: String?) -> Date? {
    guard let raw = raw?.trimmingCharacters(in: .whitespacesAndNewlines), !raw.isEmpty else {
        return nil
    }
    let fmt = ISO8601DateFormatter()
    fmt.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
    return fmt.date(from: raw) ?? isoFormatter().date(from: raw)
}

func authStatusString(_ status: EKAuthorizationStatus) -> (String, Bool) {
    switch status {
    case .fullAccess:
        return ("full_access", true)
    case .writeOnly:
        return ("write_only", false)
    case .denied:
        return ("denied", false)
    case .restricted:
        return ("restricted", false)
    case .notDetermined:
        return ("not_determined", false)
    @unknown default:
        return ("unknown", false)
    }
}

func printJSON<T: Encodable>(_ value: T) {
    let enc = JSONEncoder()
    enc.outputFormatting = [.sortedKeys]
    do {
        let data = try enc.encode(value)
        if let str = String(data: data, encoding: .utf8) {
            print(str)
        }
    } catch {
        fputs("{\"ok\":false,\"error\":\"json encode failed\"}\n", stderr)
        exit(1)
    }
}

func fail(_ message: String, code: Int32 = 1) -> Never {
    let enc = JSONEncoder()
    if let data = try? enc.encode(ErrorOut(ok: false, error: message)),
       let str = String(data: data, encoding: .utf8) {
        fputs("\(str)\n", stderr)
    } else {
        fputs("\(message)\n", stderr)
    }
    exit(code)
}

func ensureFullAccess(_ store: EKEventStore, requestIfNeeded: Bool) {
    let st = EKEventStore.authorizationStatus(for: .reminder)
    if st == .fullAccess {
        return
    }
    if !requestIfNeeded {
        let (label, _) = authStatusString(st)
        fail("Reminders full access not granted (status=\(label)). Run `baldric-reminders auth-request` or grant access in System Settings -> Privacy & Security -> Reminders.", code: 2)
    }
    let sem = DispatchSemaphore(value: 0)
    var grantedResult = false
    var errResult: Error?
    store.requestFullAccessToReminders { granted, error in
        grantedResult = granted
        errResult = error
        sem.signal()
    }
    let waitRes = sem.wait(timeout: .now() + 60)
    if waitRes == .timedOut {
        fail("Timed out waiting for macOS Reminders authorization prompt.", code: 2)
    }
    if let err = errResult {
        fail("Reminders authorization error: \(err.localizedDescription)", code: 2)
    }
    if !grantedResult {
        let (label, _) = authStatusString(EKEventStore.authorizationStatus(for: .reminder))
        fail("Reminders authorization denied (status=\(label)).", code: 2)
    }
}

func fetchAllMatching(_ store: EKEventStore, predicate: NSPredicate) -> [EKReminder] {
    let sem = DispatchSemaphore(value: 0)
    var result: [EKReminder] = []
    store.fetchReminders(matching: predicate) { reminders in
        result = reminders ?? []
        sem.signal()
    }
    let waitRes = sem.wait(timeout: .now() + 30)
    if waitRes == .timedOut {
        fail("Timed out fetching reminders from EventKit.")
    }
    return result
}

func reminderToOut(_ r: EKReminder) -> ReminderOut {
    let extId = r.calendarItemExternalIdentifier ?? r.calendarItemIdentifier
    return ReminderOut(
        external_id: extId,
        calendar_item_id: r.calendarItemIdentifier,
        list: r.calendar?.title ?? "",
        title: r.title ?? "",
        notes: r.notes ?? "",
        is_completed: r.isCompleted,
        completion_date: formatDateISO(r.completionDate),
        due_at: formatDueComponents(r.dueDateComponents),
        priority: r.priority,
        last_modified_at: formatDateISO(r.lastModifiedDate),
        creation_date: formatDateISO(r.creationDate)
    )
}

// MARK: - Commands

func cmdAuthStatus() {
    let st = EKEventStore.authorizationStatus(for: .reminder)
    let (label, granted) = authStatusString(st)
    printJSON(AuthStatusOut(status: label, granted: granted))
}

func cmdAuthRequest() {
    let store = EKEventStore()
    let sem = DispatchSemaphore(value: 0)
    var grantedResult = false
    var errResult: Error?
    store.requestFullAccessToReminders { granted, error in
        grantedResult = granted
        errResult = error
        sem.signal()
    }
    if sem.wait(timeout: .now() + 60) == .timedOut {
        fail("Timed out waiting for Reminders authorization prompt.", code: 2)
    }
    if let err = errResult {
        fail("Authorization error: \(err.localizedDescription)", code: 2)
    }
    let (label, _) = authStatusString(EKEventStore.authorizationStatus(for: .reminder))
    printJSON(AuthStatusOut(status: label, granted: grantedResult))
}

func cmdLists() {
    let store = EKEventStore()
    ensureFullAccess(store, requestIfNeeded: false)
    let cals = store.calendars(for: .reminder).map { cal in
        ListInfoOut(
            id: cal.calendarIdentifier,
            title: cal.title,
            source: cal.source?.title ?? "",
            allows_modifications: cal.allowsContentModifications
        )
    }.sorted { $0.title.localizedCaseInsensitiveCompare($1.title) == .orderedAscending }
    printJSON(ListsOut(lists: cals))
}

func cmdList(args: [String]) {
    var listNames: [String] = []
    var includeCompleted = false
    var completedSinceDays: Int? = nil

    var i = 0
    while i < args.count {
        switch args[i] {
        case "--list":
            if i + 1 < args.count {
                listNames.append(args[i + 1])
                i += 2
            } else {
                fail("Missing value for --list")
            }
        case "--include-completed":
            includeCompleted = true
            i += 1
        case "--completed-since-days":
            if i + 1 < args.count, let days = Int(args[i + 1]) {
                completedSinceDays = days
                includeCompleted = true
                i += 2
            } else {
                fail("Invalid value for --completed-since-days")
            }
        default:
            fail("Unknown argument: \(args[i])")
        }
    }

    let store = EKEventStore()
    ensureFullAccess(store, requestIfNeeded: false)

    let allCals = store.calendars(for: .reminder)
    let targetCals: [EKCalendar]
    if listNames.isEmpty {
        targetCals = allCals
    } else {
        let wanted = Set(listNames.map { $0.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() })
        targetCals = allCals.filter { wanted.contains($0.title.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()) }
    }

    if targetCals.isEmpty {
        printJSON(ListRemindersOut(lists_matched: [], reminders: []))
        return
    }

    let predicate: NSPredicate
    if includeCompleted {
        predicate = store.predicateForReminders(in: targetCals)
    } else {
        predicate = store.predicateForIncompleteReminders(withDueDateStarting: nil, ending: nil, calendars: targetCals)
    }

    let cutoffDate: Date? = completedSinceDays.map { Calendar.current.date(byAdding: .day, value: -$0, to: Date()) ?? Date.distantPast }

    let raw = fetchAllMatching(store, predicate: predicate)
    let filtered = raw.filter { r in
        if r.isCompleted, let cutoff = cutoffDate {
            let refDate = r.completionDate ?? r.lastModifiedDate ?? Date.distantPast
            return refDate >= cutoff
        }
        return true
    }

    let out = filtered.map(reminderToOut).sorted { a, b in
        if a.is_completed != b.is_completed { return !a.is_completed }
        return (a.due_at ?? "9999") < (b.due_at ?? "9999")
    }
    printJSON(ListRemindersOut(lists_matched: targetCals.map(\.title), reminders: out))
}

func cmdComplete(args: [String]) {
    var externalId: String? = nil
    var completed = true

    var i = 0
    while i < args.count {
        switch args[i] {
        case "--external-id":
            if i + 1 < args.count {
                externalId = args[i + 1]
                i += 2
            } else {
                fail("Missing value for --external-id")
            }
        case "--completed":
            if i + 1 < args.count {
                let v = args[i + 1].lowercased()
                completed = (v == "true" || v == "1" || v == "yes")
                i += 2
            } else {
                fail("Missing value for --completed")
            }
        default:
            fail("Unknown argument: \(args[i])")
        }
    }

    guard let targetId = externalId, !targetId.isEmpty else {
        fail("Missing required --external-id")
    }

    let store = EKEventStore()
    ensureFullAccess(store, requestIfNeeded: false)

    let all = fetchAllMatching(store, predicate: store.predicateForReminders(in: nil))
    guard let match = all.first(where: { $0.calendarItemExternalIdentifier == targetId || $0.calendarItemIdentifier == targetId }) else {
        fail("Reminder not found for external_id=\(targetId)", code: 3)
    }

    if match.isCompleted != completed {
        match.isCompleted = completed
        match.completionDate = completed ? Date() : nil
        do {
            try store.save(match, commit: true)
        } catch {
            fail("Failed to save reminder: \(error.localizedDescription)")
        }
    }

    printJSON(CompleteOut(
        ok: true,
        external_id: match.calendarItemExternalIdentifier ?? match.calendarItemIdentifier,
        title: match.title ?? "",
        is_completed: match.isCompleted,
        last_modified_at: formatDateISO(match.lastModifiedDate)
    ))
}

func cmdUpsert(args: [String]) {
    var listName: String? = nil
    var i = 0
    while i < args.count {
        switch args[i] {
        case "--list":
            if i + 1 < args.count {
                listName = args[i + 1]
                i += 2
            } else {
                fail("Missing value for --list")
            }
        default:
            fail("Unknown argument: \(args[i])")
        }
    }

    let stdinData = FileHandle.standardInput.readDataToEndOfFile()
    guard let payload = try? JSONDecoder().decode(UpsertIn.self, from: stdinData) else {
        fail("Failed to decode UpsertIn JSON from stdin")
    }

    let store = EKEventStore()
    ensureFullAccess(store, requestIfNeeded: false)

    let targetCal: EKCalendar
    if let name = listName?.trimmingCharacters(in: .whitespacesAndNewlines), !name.isEmpty {
        let wanted = name.lowercased()
        if let found = store.calendars(for: .reminder).first(where: { $0.title.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() == wanted }) {
            targetCal = found
        } else {
            fail("Reminders list '\(name)' not found")
        }
    } else if let defCal = store.defaultCalendarForNewReminders() {
        targetCal = defCal
    } else {
        fail("No default Reminders list available")
    }

    let reminder: EKReminder
    if let extId = payload.external_id, !extId.isEmpty {
        let all = fetchAllMatching(store, predicate: store.predicateForReminders(in: nil))
        if let existing = all.first(where: { $0.calendarItemExternalIdentifier == extId || $0.calendarItemIdentifier == extId }) {
            reminder = existing
        } else {
            reminder = EKReminder(eventStore: store)
            reminder.calendar = targetCal
        }
    } else {
        reminder = EKReminder(eventStore: store)
        reminder.calendar = targetCal
    }

    reminder.title = payload.title
    if let notes = payload.notes {
        reminder.notes = notes
    }
    if let due = payload.due_at {
        reminder.dueDateComponents = parseDueComponents(due)
    }
    if let prio = payload.priority {
        reminder.priority = prio
    }
    if let alarmStr = payload.alarm_at, let alarmDate = parseISO(alarmStr) {
        reminder.alarms = [EKAlarm(absoluteDate: alarmDate)]
    }

    do {
        try store.save(reminder, commit: true)
    } catch {
        fail("Failed to save reminder: \(error.localizedDescription)")
    }

    printJSON(UpsertOut(
        ok: true,
        external_id: reminder.calendarItemExternalIdentifier ?? reminder.calendarItemIdentifier,
        title: reminder.title ?? "",
        list: reminder.calendar?.title ?? "",
        is_completed: reminder.isCompleted,
        last_modified_at: formatDateISO(reminder.lastModifiedDate)
    ))
}

// MARK: - Entry Point

let cliArgs = Array(CommandLine.arguments.dropFirst())
guard let subcmd = cliArgs.first else {
    fputs("Usage: baldric-reminders <auth-status|auth-request|lists|list|complete|upsert> [options]\n", stderr)
    exit(64)
}

switch subcmd {
case "auth-status":
    cmdAuthStatus()
case "auth-request":
    cmdAuthRequest()
case "lists":
    cmdLists()
case "list":
    cmdList(args: Array(cliArgs.dropFirst()))
case "complete":
    cmdComplete(args: Array(cliArgs.dropFirst()))
case "upsert":
    cmdUpsert(args: Array(cliArgs.dropFirst()))
default:
    fail("Unknown subcommand: \(subcmd)", code: 64)
}
