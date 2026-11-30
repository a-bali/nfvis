// Hosts are always the server-ranked top ten, not a paginated table.
export function topPageBounds(view: string, page: number): [number, number] {
  return view === 'hosts' ? [10, 0] : [50, page * 50];
}
