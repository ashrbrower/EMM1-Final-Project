# EMM1-Final-Project
For Big Data Tools and Techniques, Fall 2026

# Notes/Observations
I ran all components on my local machine via Docker (Cassandra, Neo4j, MinIO, and Kafka). I manually uploaded .csvs to MinIO locally. I did not work extensively with the logging portion of the project. If anything, it's a barebones presentation of the final project. Since I am not a software engineer (I'm more math-oriented), I spent most of my time analyzing LLM output, learning what each piece does. I felt it was more important to approach this project from the perspective of learning how a pipeline like this works, with all of these separate pieces communicating with each other, than it was to focus on a grade. I hope you'll agree.

I chose to work in a Jupyter Notebook environment. The main file is projectnotebook.ipynb. The supplemental notebooks are all related to running Kafka to simulate a streaming service. I uploaded my docker-compose.yaml file as-is, as there is no sensitive data contained within (as I ran everything on my local machine).

My project, in general, adheres to an **ELT pipeline** - I first extract and load the .csvs into the notebook, then do all of the transformations - i.e. Parquet conversions, Gold transformations, etc. Do note however that validate_media.py follows an ETL flow, as does my Kafka streaming service; for Kafka, live events get extracted from judgments.raw, validated, deduplicated, and routed before being loaded into the streaming databases (Cassandra/Neo4J). Aggregating these later return to an ELT formula.

## Header Inspection Outputs

PS E:\School\Rowan\Big Data Tools and Techniques\Final Project\E-MM1> Get-Content datasets\e-mm1_100m\infos\image.csv -Head 5
encord_image_id,source_dataset,dataset_license,file_id,file_name,save_folder
2335193,Google Conceptual Captions,The dataset may be freely used for any purpose,https://media.gettyimages.com/photos/cristiano-dos-santos-rodrigues-during-the-team-presentation-of-nac-picture-id159490781?s=612x612,gcc_0.jpg,e-mm1_100m_only
1770372,Google Conceptual Captions,The dataset may be freely used for any purpose,https://i.pinimg.com/736x/13/95/22/13952292957f7a342cd1c21dddedf3c8--classic-wall-clocks-townhouse.jpg,gcc_1.jpg,e-mm1_100m_only
2067925,Google Conceptual Captions,The dataset may be freely used for any purpose,https://dewetswild.files.wordpress.com/2016/03/umlalazi-23-march-2016-3.jpg,gcc_2.jpg,e-mm1_100m_only
1007874,Google Conceptual Captions,The dataset may be freely used for any purpose,http://l7.alamy.com/zooms/c05def9ec22f4657a606496127654ebe/the-propeller-and-engine-aircraft-in-closeup-g2h7mx.jpg,gcc_3.jpg,e-mm1_100m_only


PS E:\School\Rowan\Big Data Tools and Techniques\Final Project\E-MM1> Get-Content datasets\e-mm1_100m\infos\points.csv -Head 5
encord_points_id,source_dataset,dataset_license,file_id,file_name,save_folder
499946,OpenShape,Apache-2.0,b8a627abd2374293a636fe21c211e966,b8a627abd2374293a636fe21c211e966.npy,e-mm1_100m_only
465862,OpenShape,Apache-2.0,bd7703bba0ab41038fb7f953b7bd7d2b,bd7703bba0ab41038fb7f953b7bd7d2b.npy,e-mm1_100m_only
320764,OpenShape,Apache-2.0,0d4df7a0a7f44fc3a709958da9cd300d,0d4df7a0a7f44fc3a709958da9cd300d.npy,e-mm1_100m_only
320365,OpenShape,Apache-2.0,2b29440aed37430ea7d7719eba023600,2b29440aed37430ea7d7719eba023600.npy,shared


PS E:\School\Rowan\Big Data Tools and Techniques\Final Project\E-MM1> Get-Content datasets\e-mm1_100m\infos\text.csv -Head 5
encord_text_id,caption,source_dataset,dataset_license
0,A bicycle replica with a clock as the front wheel.,COCO,CC-4.0
1,A room with blue walls and a white sink and door.,COCO,CC-4.0
2,A car that seems to be parked illegally behind a legally parked car,COCO,CC-4.0
3,A large passenger airplane flying through the air.,COCO,CC-4.0


PS E:\School\Rowan\Big Data Tools and Techniques\Final Project\E-MM1> Get-Content datasets\e-mm1_100m\nn_1\data_groups.csv -Head 5
encord_text_id,encord_video_id,encord_audio_id,encord_image_id,encord_points_id,nn_index
0,29269,1904273,1744720,166365,1
1,768099,1194855,345694,66526,1
2,3573647,780920,1592744,107941,1
3,1224575,1876844,83841,429553,1


PS E:\School\Rowan\Big Data Tools and Techniques\Final Project\E-MM1> Get-Content datasets\e-mm1_100m\nn_1\data_groups.csv -Head 5
encord_text_id,encord_video_id,encord_audio_id,encord_image_id,encord_points_id,nn_index
0,29269,1904273,1744720,166365,1
1,768099,1194855,345694,66526,1
2,3573647,780920,1592744,107941,1
3,1224575,1876844,83841,429553,1
PS E:\School\Rowan\Big Data Tools and Techniques\Final Project\E-MM1> Get-Content datasets\e-mm1_1m\triplets.csv -Head 5

encord_text_id,annotated_modality,paired_modality,encord_annotated_id,encord_paired_id,annotation
124188,audio,image,36699,80177,2
153268,audio,image,67735,63662,1
118959,audio,image,17830,40728,2
135887,audio,image,71426,115572,3


PS E:\School\Rowan\Big Data Tools and Techniques\Final Project\E-MM1> Get-Content datasets\e-mm1_1m\triplets.csv -Head 5

encord_text_id,annotated_modality,paired_modality,encord_annotated_id,encord_paired_id,annotation
124188,audio,image,36699,80177,2
153268,audio,image,67735,63662,1
118959,audio,image,17830,40728,2
135887,audio,image,71426,115572,3
PS E:\School\Rowan\Big Data Tools and Techniques\Final Project\E-MM1> Get-Content datasets\e-mm1_1m\annotation_mapping.csv -Head 5
annotation,annotation-numeric
Good Match,1
Partial Match,2
No Match,3
