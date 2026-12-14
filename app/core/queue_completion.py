"""Reconcile displayed queue entries with confirmed filing outcomes."""
def filed_names(conn, filenames, movies=False):
    names = list(dict.fromkeys(name for name in filenames if isinstance(name, str)))
    table = 'processed_movies' if movies else 'processed_files'
    found = set()
    for offset in range(0, len(names), 400):
        batch = names[offset:offset + 400]
        placeholders = ','.join('?' for _ in batch)
        found.update(row[0] for row in conn.execute(
            f"SELECT filename FROM {table} WHERE status='filed' AND filename IN ({placeholders})", batch))
    return sorted(found)
