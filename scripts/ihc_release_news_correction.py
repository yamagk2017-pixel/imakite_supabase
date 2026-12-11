"""Plan a news-only correction of the latest committed release, preserving its inputs.

The returned plan does not publish or write to the database. Corrections requiring
different tracks must use a full selection rebuild instead.
"""
import copy

from ihc_release_core import select_update, timestamp

CORRECTION = 'representative-performers-v1'


def plan_news_correction(state, news, corrected_at):
    project, run = state['project'], state['latest_run']
    if state['pending_runs'] or run['status'] != 'committed':
        raise ValueError('A release is pending; reconcile it before correcting news')
    if run['cutoff'] != project['last_cutoff'] or run['target_tracks'] != project['current_tracks']:
        raise ValueError('Only the current committed release may be corrected')
    if run['evidence'].get('correction', {}).get('kind') == CORRECTION:
        raise ValueError('Representative news correction already applied')
    cutoff = timestamp(run['cutoff'] + 'T00:00:00+09:00')

    def article_ids(group_id):
        return sorted({a['_id'] for a in news if group_id in a['group_ids']
                       and timestamp(a['publishedAt']) < cutoff})

    for excluded in run['evidence']['exclusions']:
        if (excluded['reason'] == 'popularity_below_10_without_observed_wildcard'
                and article_ids(excluded['group_id'])):
            raise ValueError('Newly eligible group requires full selection rebuild: ' + excluded['group_id'])

    candidates = copy.deepcopy(run['evidence']['candidates'])
    changes = []
    for row in candidates:
        news_ids = article_ids(row['group_id'])
        if not set(row['activity']['news_ids']) <= set(news_ids):
            raise ValueError('Existing news evidence disappeared; inspect source changes first')
        points = 10 if news_ids else 0
        total = row['base_points'] + points + row['youtube_points']
        if points != row['news_points']:
            changes.append({'group_id': row['group_id'], 'group_name': row['group_name'],
                            'old_total': row['total_points'], 'total': total})
        row.update(news_points=points, news_count=len(news_ids), total_points=total)
        row['activity']['news_ids'] = news_ids
    candidates.sort(key=lambda r: (-r['total_points'], r['ihc_rank'],
                                  -int(r['release_date'].replace('-', '')),
                                  r['group_id'], r['album_id'], r['track_id']))
    target, added = select_update(run['before_tracks'], candidates, set())
    if {r['track_id'] for r in target} != {r['track_id'] for r in run['target_tracks']}:
        raise ValueError('Track membership changed; use a full selection rebuild')
    if {r['track_id'] for r in added} != {r['track_id'] for r in run['added_tracks']}:
        raise ValueError('Added-track membership changed; preserve publication history')

    evidence = copy.deepcopy(run['evidence'])
    evidence.update(candidates=candidates, news_articles=len(news), news_source_snapshot=copy.deepcopy(news))
    evidence['correction'] = {'kind': CORRECTION, 'corrected_at': corrected_at,
                              'original_revision': project['revision'], 'original_run': copy.deepcopy(run)}
    return {'run_id': run['id'], 'cutoff': run['cutoff'], 'expected_revision': project['revision'],
            'before_tracks': copy.deepcopy(run['target_tracks']), 'target_tracks': target,
            'added_tracks': added, 'evidence': evidence, 'changes': changes}
