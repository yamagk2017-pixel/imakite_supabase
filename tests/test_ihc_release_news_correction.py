"""Corrections preserve frozen ranking inputs, history, and the original receipt."""
import copy
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from ihc_release_core import select_update
from ihc_release_news_correction import plan_news_correction


class NewsCorrection(unittest.TestCase):
    def setUp(self):
        before = [{'track_id': 'old'+str(i), 'group_id': 'old'+str(i)} for i in range(50)]
        candidates = [dict(track_id=gid, group_id=gid, group_name=gid, spotify_artist_id=gid,
                           base_points=base, youtube_points=6, news_points=0, total_points=base+6,
                           news_count=0, ihc_rank=i+1, release_date='2026-12-09', album_id=gid,
                           activity={'news_ids': [], 'video_ids': ['video']})
                      for i, (gid, base) in enumerate([('first', 90), ('second', 65), ('cat', 64)])]
        target, added = select_update(before, candidates, set())
        run = dict(id='run', cutoff='2026-12-12', status='committed', before_tracks=before,
                   target_tracks=target, added_tracks=added,
                   evidence={'candidates': candidates, 'exclusions': []})
        self.state = dict(project={'last_cutoff':run['cutoff'], 'current_tracks':target, 'revision':6},
                          latest_run=run, pending_runs=0)
        self.news = [{'_id':'radio', 'publishedAt':'2026-11-22T12:00:00Z', 'group_ids':['cat']}]

    def plan(self):
        return plan_news_correction(self.state, self.news, '2026-12-12T01:00:00+09:00')

    def test_reorders_added_tracks_without_changing_inputs_or_membership(self):
        original = copy.deepcopy(self.state)
        plan = self.plan()
        self.assertEqual([r['group_id'] for r in plan['added_tracks']], ['first', 'cat', 'second'])
        self.assertEqual(plan['added_tracks'][1]['total_points'], 80)
        self.assertEqual(plan['added_tracks'][1]['base_points'], 64)
        self.assertEqual(plan['added_tracks'][1]['youtube_points'], 6)
        self.assertEqual(plan['target_tracks'][3:], original['latest_run']['target_tracks'][3:])
        self.assertEqual(plan['evidence']['correction']['original_run'], original['latest_run'])
        self.assertEqual(self.state, original)

    def test_other_groups_are_rescored_too_and_multiple_articles_still_award_ten(self):
        self.news += [dict(self.news[0], _id='event'), dict(self.news[0], _id='other', group_ids=['second'])]
        plan = self.plan()
        cat = next(r for r in plan['added_tracks'] if r['group_id']=='cat')
        self.assertEqual(cat['news_count'], 2)
        self.assertEqual(cat['news_points'], 10)
        self.assertEqual(len(plan['changes']), 2)

    def test_articles_at_cutoff_do_not_change_frozen_week(self):
        self.news[0]['publishedAt'] = '2026-12-11T15:00:00Z'
        self.assertEqual(self.plan()['changes'], [])

    def test_newly_eligible_group_requires_full_rebuild(self):
        self.state['latest_run']['evidence']['exclusions'] = [
            {'group_id':'new', 'reason':'popularity_below_10_without_observed_wildcard'}]
        self.news[0]['group_ids'].append('new')
        with self.assertRaisesRegex(ValueError, 'full selection rebuild'):
            self.plan()

    def test_missing_old_news_evidence_stops_correction(self):
        self.state['latest_run']['evidence']['candidates'][0]['activity']['news_ids'] = ['missing']
        with self.assertRaisesRegex(ValueError, 'evidence disappeared'):
            self.plan()

    def test_pending_later_or_already_corrected_run_is_rejected(self):
        for field, value, message in [('pending', 1, 'pending'),
                                      ('cutoff', '2026-12-19', 'current committed'),
                                      ('corrected', True, 'already applied')]:
            with self.subTest(field=field):
                original = copy.deepcopy(self.state)
                if field=='pending':
                    self.state['pending_runs'] = value
                elif field=='cutoff':
                    self.state['project']['last_cutoff'] = value
                else:
                    self.state['latest_run']['evidence']['correction'] = {'kind':'representative-performers-v1'}
                with self.assertRaisesRegex(ValueError, message):
                    self.plan()
                self.state = original


if __name__ == '__main__':
    unittest.main()
