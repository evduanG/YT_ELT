import requests
import json
import os 
from datetime import date


# from dotenv import load_dotenv
# load_dotenv(dotenv_path="./.env")
# API_KEY = os.getenv("API_KEY")


from airflow.decorators import task
from airflow.models import  Variable

# "MrBeast"
CHANNEL_HANDLE = Variable.get("CHANNEL_HANDLE") 
API_KEY =  Variable.get("API_KEY")

MAX_RESULT = 50

@task
def get_playlist_id ():
    try:

        url = f"https://youtube.googleapis.com/youtube/v3/channels?part=contentDetails&forHandle={CHANNEL_HANDLE}&key={API_KEY}"

        response = requests.get(url)

        response.raise_for_status()

        data = response.json()

        # print (json.dumps(data, indent=4))

        channel_item = data["items"][0]
        channel_playlist_id = channel_item["contentDetails"]["relatedPlaylists"]['uploads']

        # print(channel_playlist_id)
        return channel_playlist_id
    except requests.exceptions.RequestException as e:
        raise e

@task
def get_video_ids(playlist_id):
    video_ids =[]
    page_token= None
    base_url = f"https://youtube.googleapis.com/youtube/v3/playlistItems?part=contentDetails&maxResults={MAX_RESULT}&playlistId={playlist_id}&key={API_KEY}"

    try:
        while True:
            url = base_url
            if page_token:
                url += f"&pageToken={page_token}"

            response = requests.get(url)
            response.raise_for_status()
            data = response.json()

            for item in data.get('items', []):
                video_id = item['contentDetails']['videoId']
                video_ids.append(video_id)

            page_token = data.get('nextPageToken', None)
            
            if not page_token:
                break

        return video_ids
    except requests.exceptions.RequestException as e:
        raise e

@task
def extract_video_data(video_ids_lst):
    extracted_data = []
        
    def batch_list(video_ids_lst, batch_size):
        for videos_idx in range(0, len(video_ids_lst), batch_size):
            yield video_ids_lst[videos_idx: videos_idx + batch_size]

    try :
        for batch in batch_list(video_ids_lst, MAX_RESULT):
            video_ids_str = ",".join(batch)
            url = f"https://youtube.googleapis.com/youtube/v3/videos?part=contentDetails&part=snippet&part=statistics&id={video_ids_str}&key={API_KEY}"
            
            response = requests.get(url)
            response.raise_for_status()
            data = response.json()
            
            for item in data.get('items', []):
                video_id = item['id']
                content_details = item['contentDetails']
                snippet = item['snippet']
                statistics = item['statistics']

                video_data = {
                    "video_id":video_id,
                    "title":snippet['title'],
                    "publishedAt": snippet['publishedAt'],
                    "duration": content_details['duration'],
                    "viewCount": statistics.get('viewCount', None),
                    "likeCount":  statistics.get('likeCount', None),
                    "commentCount":  statistics.get('commentCount', None)
                }
                extracted_data.append(video_data)

        return extracted_data

        
    except requests.exceptions.RequestException as e:
        raise e

@task
def save_to_json(extract_data):
    file_path = f"./data/YT_data_{date.today()}.json"

    with open (file_path, "w", encoding='utf-8') as json_outfile:
        json.dump(extract_data, json_outfile, indent=4, ensure_ascii=False)



if __name__ == "__main__":
    playlist_id = get_playlist_id()   
    videos_ids = get_video_ids(playlist_id)
    extract_data = extract_video_data(videos_ids)
    save_to_json(extract_data)