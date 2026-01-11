#!/usr/bin/env python3
"""
Reddit Pain Point Analyzer
Extracts and analyzes common problems and pain points from Reddit communities.
"""

import os
import praw
from dotenv import load_dotenv
from datetime import datetime
import json
from collections import Counter
import re

# Load environment variables
load_dotenv()


class RedditPainPointAnalyzer:
    """
    A tool to analyze Reddit posts and comments for common pain points and problems.
    """

    def __init__(self):
        """Initialize Reddit API connection using PRAW."""
        self.reddit = praw.Reddit(
            client_id=os.getenv('REDDIT_CLIENT_ID'),
            client_secret=os.getenv('REDDIT_CLIENT_SECRET'),
            user_agent=os.getenv('REDDIT_USER_AGENT')
        )
        self.pain_point_keywords = [
            'problem', 'issue', 'struggle', 'frustrated', 'difficult',
            'hard to', 'can\'t', 'unable to', 'need help', 'how do i',
            'why is', 'annoying', 'pain', 'challenge', 'obstacle'
        ]

    def analyze_subreddit(self, subreddit_name, post_limit=100, time_filter='week'):
        """
        Analyze a subreddit for pain points.

        Args:
            subreddit_name (str): Name of the subreddit to analyze
            post_limit (int): Number of posts to analyze
            time_filter (str): Time filter (hour, day, week, month, year, all)

        Returns:
            dict: Analysis results containing pain points and statistics
        """
        print(f"Analyzing r/{subreddit_name}...")

        subreddit = self.reddit.subreddit(subreddit_name)
        pain_points = []
        post_count = 0

        try:
            # Analyze top posts from the specified time period
            for post in subreddit.top(time_filter=time_filter, limit=post_limit):
                post_count += 1

                # Check if post title/body indicates a pain point
                if self._contains_pain_point(post.title) or self._contains_pain_point(post.selftext):
                    pain_point = {
                        'title': post.title,
                        'score': post.score,
                        'num_comments': post.num_comments,
                        'url': f"https://reddit.com{post.permalink}",
                        'created_utc': datetime.fromtimestamp(post.created_utc).isoformat(),
                        'text': post.selftext[:500] if post.selftext else ""  # First 500 chars
                    }
                    pain_points.append(pain_point)

                # Also check top comments for pain points
                post.comments.replace_more(limit=0)  # Remove MoreComments objects
                for comment in post.comments.list()[:5]:  # Top 5 comments
                    if self._contains_pain_point(comment.body):
                        pain_point = {
                            'type': 'comment',
                            'text': comment.body[:500],
                            'score': comment.score,
                            'url': f"https://reddit.com{post.permalink}",
                            'created_utc': datetime.fromtimestamp(comment.created_utc).isoformat()
                        }
                        pain_points.append(pain_point)

            print(f"Analyzed {post_count} posts, found {len(pain_points)} potential pain points")

            return {
                'subreddit': subreddit_name,
                'analyzed_posts': post_count,
                'pain_points_found': len(pain_points),
                'pain_points': pain_points,
                'timestamp': datetime.now().isoformat()
            }

        except Exception as e:
            print(f"Error analyzing subreddit: {str(e)}")
            return None

    def _contains_pain_point(self, text):
        """
        Check if text contains pain point indicators.

        Args:
            text (str): Text to analyze

        Returns:
            bool: True if text contains pain point keywords
        """
        if not text:
            return False

        text_lower = text.lower()
        return any(keyword in text_lower for keyword in self.pain_point_keywords)

    def analyze_multiple_subreddits(self, subreddit_list, post_limit=50):
        """
        Analyze multiple subreddits for pain points.

        Args:
            subreddit_list (list): List of subreddit names
            post_limit (int): Number of posts to analyze per subreddit

        Returns:
            dict: Combined analysis results
        """
        all_results = []

        for subreddit_name in subreddit_list:
            result = self.analyze_subreddit(subreddit_name, post_limit)
            if result:
                all_results.append(result)

        return {
            'total_subreddits_analyzed': len(all_results),
            'results': all_results,
            'timestamp': datetime.now().isoformat()
        }

    def save_results(self, results, filename='pain_points_analysis.json'):
        """
        Save analysis results to a JSON file.

        Args:
            results (dict): Analysis results
            filename (str): Output filename
        """
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(results, f, indent=2, ensure_ascii=False)

        print(f"Results saved to {filename}")


def main():
    """Main function to run the analyzer."""
    print("Reddit Pain Point Analyzer")
    print("=" * 50)

    # Check if credentials are configured
    if not os.getenv('REDDIT_CLIENT_ID'):
        print("\nError: Reddit API credentials not configured!")
        print("Please copy .env.example to .env and add your credentials.")
        print("You need to apply for Reddit API access first.")
        return

    # Initialize analyzer
    analyzer = RedditPainPointAnalyzer()

    # Example: Analyze specific subreddits
    # Modify this list based on your target communities
    subreddits_to_analyze = [
        'Entrepreneur',
        'SaaS',
        'startups'
    ]

    print("\nAnalyzing subreddits:", ', '.join(subreddits_to_analyze))
    print("This may take a few minutes...\n")

    # Run analysis
    results = analyzer.analyze_multiple_subreddits(subreddits_to_analyze, post_limit=50)

    # Save results
    analyzer.save_results(results)

    # Print summary
    print("\n" + "=" * 50)
    print("Analysis Complete!")
    print(f"Total pain points found: {sum(r['pain_points_found'] for r in results['results'])}")
    print("\nCheck pain_points_analysis.json for detailed results.")


if __name__ == "__main__":
    main()
