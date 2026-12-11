"""News attribution through group appearances and individual representatives."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from ihc_release_core import build_candidates, timestamp
from ihc_release_sources import Sources


CAT_GROUP = '76c5c83c-e731-4dad-b0d8-a49d40b142f8'


def article(article_id='radio', related=None, representatives=None, published='2026-11-22T12:00:00Z'):
    return {'_id': article_id, 'publishedAt': published,
            'relatedGroups': related, 'representativePerformers': representatives}


def representative(group_id=CAT_GROUP):
    return {'name': '出演者', 'group': {'imdGroupId': group_id}}


class NewsAttribution(unittest.TestCase):
    cutoff = timestamp('2026-12-12T00:00:00+09:00')

    def source(self, articles):
        http = Mock()
        http.json.return_value = {'result': articles}
        with patch.dict('os.environ', {'SANITY_PROJECT_ID': 'project', 'SANITY_DATASET': 'production'}):
            return Sources(http, Mock(), [])

    def activity(self, source, group_id=CAT_GROUP):
        return source.activity({'group_id': group_id, 'youtube_channels': []}, self.cutoff)

    def test_representative_only_article_counts_without_related_groups(self):
        source = self.source([article(representatives=[representative()])])
        self.assertEqual(self.activity(source)['news_ids'], ['radio'])

    def test_related_group_only_article_still_counts(self):
        source = self.source([article(related=[{'imdGroupId': CAT_GROUP}])])
        self.assertEqual(self.activity(source)['news_ids'], ['radio'])

    def test_same_group_in_both_fields_and_multiple_representatives_counts_once(self):
        source = self.source([article(related=[{'imdGroupId': CAT_GROUP}],
                                      representatives=[representative(), representative()])])
        self.assertEqual(self.activity(source)['news_ids'], ['radio'])
        self.assertEqual(source.news[0]['group_ids'], [CAT_GROUP])

    def test_multiple_groups_each_receive_the_same_article(self):
        source = self.source([article(related=[{'imdGroupId': 'direct-group'}],
                                      representatives=[representative(), representative('other-group')])])
        for group_id in (CAT_GROUP, 'direct-group', 'other-group'):
            with self.subTest(group_id=group_id):
                self.assertEqual(self.activity(source, group_id)['news_ids'], ['radio'])
        self.assertEqual(self.activity(source, 'unrelated-group')['news_ids'], [])

    def test_names_without_group_ids_do_not_attribute_news(self):
        source = self.source([article(related=[{'groupNameJa': '猫の眼に宇宙'}], representatives=[
            {'name': '有松祐梨'}, {'name': '有田珠莉', 'group': None},
            {'group': {'groupNameJa': '猫の眼に宇宙'}}, representative(''), representative('  '),
        ]), article('empty')])
        self.assertEqual(self.activity(source)['news_ids'], [])
        self.assertEqual(source.news, [])

    def test_representative_article_must_precede_cutoff(self):
        source = self.source([article('before', representatives=[representative()],
                                      published='2026-12-11T14:59:59Z'),
                              article('at-cutoff', representatives=[representative()],
                                      published='2026-12-11T15:00:00Z'),
                              article('after', representatives=[representative()],
                                      published='2026-12-11T15:00:01Z')])
        self.assertEqual(self.activity(source)['news_ids'], ['before'])

    def test_representative_news_awards_ten_points_and_allows_low_popularity(self):
        source = self.source([article(representatives=[representative(), representative()]),
                              article('event', representatives=[representative()])])
        source.catalog = lambda group: [{'id': 'album', 'release_date': '2026-12-09',
                                        'release_date_precision': 'day', 'name': 'Dinosour'}]
        source.first_track = lambda album: {'id': 'track', 'name': 'Sailing My Destiny',
                                            'is_playable': True, 'artist_ids': ['artist']}
        groups = [{'group_id': CAT_GROUP, 'group_name': '猫の眼に宇宙',
                   'spotify_artist_id': 'artist', 'youtube_channels': []}]
        scores = {CAT_GROUP: {'total_score': 64.20670401159082, 'artist_popularity': 7,
                             'rank': 4, 'week_end_date': '2026-12-11'}}
        candidates, excluded = build_candidates(groups, scores, source, '2026-12-12', set())
        self.assertEqual(excluded, [])
        self.assertEqual(candidates[0]['news_points'], 10)
        self.assertEqual(candidates[0]['news_count'], 2)
        self.assertAlmostEqual(candidates[0]['total_points'], 74.20670401159082)
        self.assertTrue(candidates[0]['wildcard'])


if __name__ == '__main__':
    unittest.main()
